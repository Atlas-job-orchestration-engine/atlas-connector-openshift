package io.atlas.platform.runtime;

import io.atlas.platform.contracts.ExecutionObservation.Evidence;
import io.atlas.platform.contracts.NativeExecutionAdapter;
import io.atlas.platform.contracts.NativeExecutionAdapter.Disposition;
import io.atlas.platform.contracts.NativeExecutionAdapter.Submission;
import io.atlas.platform.contracts.NativeObservationAdapter;
import io.atlas.platform.contracts.NativeObservationAdapter.Result;
import io.atlas.platform.contracts.NativeObservationAdapter.Status;
import io.atlas.platform.runtime.WorkerLedger.Attempt;
import io.atlas.platform.runtime.WorkerLedger.Outbound;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

/**
 * The worker's engine (audit F-03): {@code concurrency} advance threads and {@code relay-threads} relay threads,
 * each claiming batches with {@code FOR UPDATE SKIP LOCKED}, so they never contend for the same attempt or fact.
 * A thread that finds work loops again at once; an idle thread sleeps {@code idle-ms}. On shutdown the threads
 * finish the batch in hand and stop (rolling updates, audit F-07); anything unfinished is re-claimed after its
 * lease by the next instance.
 */
final class WorkerTasks implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerTasks.class);
    private final WorkerLedger ledger;
    private final NativeExecutionAdapter execution;
    private final NativeObservationAdapter observation;
    private final KafkaTemplate<String, String> kafka;
    private final MeterRegistry meters;
    private final int concurrency;
    private final int claimBatch;
    private final int relayThreads;
    private final int relayBatch;
    private final long idleMs;
    private final long relayTimeoutMs;
    private final Duration uncertainGrace;
    private final AtomicLong lastAdvance = new AtomicLong(System.currentTimeMillis());
    private final AtomicLong lastRelay = new AtomicLong(System.currentTimeMillis());
    private final List<Thread> threads = new ArrayList<>();
    private volatile boolean running;

    WorkerTasks(
            WorkerLedger ledger,
            NativeExecutionAdapter execution,
            NativeObservationAdapter observation,
            KafkaTemplate<String, String> kafka,
            ObjectProvider<MeterRegistry> meters,
            @Value("${atlas.worker.concurrency:8}") int concurrency,
            @Value("${atlas.worker.claim-batch:4}") int claimBatch,
            @Value("${atlas.worker.relay-threads:2}") int relayThreads,
            @Value("${atlas.worker.relay-batch:200}") int relayBatch,
            @Value("${atlas.worker.idle-ms:200}") long idleMs,
            @Value("${atlas.worker.relay-timeout-ms:20000}") long relayTimeoutMs,
            @Value("${atlas.worker.uncertain-grace-seconds:600}") long uncertainGraceSeconds) {
        this.ledger = ledger;
        this.execution = execution;
        this.observation = observation;
        this.kafka = kafka;
        this.meters = meters.getIfAvailable(() -> Metrics.globalRegistry);
        this.concurrency = Math.max(1, concurrency);
        this.claimBatch = Math.max(1, claimBatch);
        this.relayThreads = Math.max(1, relayThreads);
        this.relayBatch = Math.max(1, relayBatch);
        this.idleMs = Math.max(10, idleMs);
        this.relayTimeoutMs = Math.max(1_000, relayTimeoutMs);
        this.uncertainGrace = Duration.ofSeconds(Math.max(0, uncertainGraceSeconds));
    }

    // ------------------------------------------------------------------ lifecycle

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        for (int i = 0; i < concurrency; i++) {
            threads.add(
                    Thread.ofPlatform().name("atlas-advance-" + i).start(() -> loop(this::advanceOnce, lastAdvance)));
        }
        for (int i = 0; i < relayThreads; i++) {
            threads.add(Thread.ofPlatform().name("atlas-relay-" + i).start(() -> loop(this::relayOnce, lastRelay)));
        }
        LOG.info(
                "Worker engine started: {} advance threads (batch {}), {} relay threads (batch {})",
                concurrency,
                claimBatch,
                relayThreads,
                relayBatch);
    }

    @Override
    public synchronized void stop() {
        running = false;
        long until = System.currentTimeMillis() + 25_000;
        for (Thread thread : threads) {
            try {
                thread.join(Math.max(1, until - System.currentTimeMillis()));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        threads.clear();
        LOG.info("Worker engine stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** Stops after the Kafka listener (higher phase stops first): no new intake, then drain what is in hand. */
    @Override
    public int getPhase() {
        return 0;
    }

    /** False when an advance or relay thread has not completed a round for {@code stale} (watchdog, audit F-08). */
    boolean healthy(Duration stale) {
        long cutoff = System.currentTimeMillis() - stale.toMillis();
        return !running || (lastAdvance.get() >= cutoff && lastRelay.get() >= cutoff);
    }

    String loopAges() {
        long now = System.currentTimeMillis();
        return "advance " + (now - lastAdvance.get()) / 1000 + "s ago, relay " + (now - lastRelay.get()) / 1000
                + "s ago";
    }

    private interface Round {
        boolean run() throws Exception;
    }

    private void loop(Round round, AtomicLong heartbeat) {
        while (running) {
            boolean busy = false;
            try {
                busy = round.run();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception error) {
                LOG.warn(
                        "Worker round failed, retrying ({}: {})",
                        error.getClass().getSimpleName(),
                        error.getMessage());
                pause(1_000);
            }
            heartbeat.set(System.currentTimeMillis());
            if (!busy) {
                pause(idleMs);
            }
        }
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    // ------------------------------------------------------------------ advance

    /** Kept for tests and single-step use: one claim, processed on the calling thread. */
    void advance() {
        ledger.claim().ifPresent(this::process);
    }

    private boolean advanceOnce() {
        List<Attempt> claimed = ledger.claim(claimBatch);
        for (Attempt attempt : claimed) {
            try {
                process(attempt);
            } catch (RuntimeException error) {
                // The lease expires and the attempt is claimed again; the fence discards any late write.
                LOG.warn(
                        "Attempt {} not advanced ({}: {})",
                        attempt.id(),
                        error.getClass().getSimpleName(),
                        error.getMessage());
            }
        }
        return !claimed.isEmpty();
    }

    private void process(Attempt attempt) {
        switch (attempt.state()) {
            case "PENDING" -> submitted(attempt, execution.submit(attempt.command()));
            case "DISPATCHING" -> recover(attempt);
            case "RECONCILING" -> reconcile(attempt);
            default ->
                ledger.recordObservation(
                        attempt,
                        observation.observe(
                                attempt.command(), attempt.nativeId(), attempt.state(), attempt.cancelRequested()),
                        observation.evidenceSource());
        }
    }

    private void submitted(Attempt attempt, Submission submission) {
        meters.counter(
                        "atlas.worker.submissions",
                        "disposition",
                        submission.disposition().name())
                .increment();
        if (submission.disposition() == Disposition.UNCERTAIN) {
            Submission check = execution.lookup(attempt.command()).orElse(null);
            if (check != null && check.lookupUnsupported()) {
                ledger.recordSubmission(attempt, submission, execution.evidenceSource()); // UNKNOWN, as before
                return;
            }
            // The outcome will be settled by lookup (state stays DISPATCHING): never by a blind second create.
            ledger.retryLater(attempt);
            return;
        }
        ledger.recordSubmission(attempt, submission, execution.evidenceSource());
    }

    /**
     * DISPATCHING: a submit whose outcome is unknown, either because the adapter could not tell or because the
     * worker died before recording it (audit F-01). Look the native execution up by its deterministic identity.
     */
    private void recover(Attempt attempt) {
        Submission found = execution.lookup(attempt.command()).orElse(null);
        String source = execution.evidenceSource();
        if (found == null) {
            if (attempt.cancelRequested()) {
                count("cancelled-not-found");
                ledger.record(
                        attempt,
                        "CONTROL_OBSERVATION",
                        "CANCELLED",
                        null,
                        null,
                        new Evidence("WORKER_LEDGER", "CANCELLED_BEFORE_SUBMIT (not found after uncertain submit)"));
            } else if (attempt.deadlinePassed()) {
                count("not-submitted");
                ledger.record(
                        attempt,
                        "SUBMISSION_REJECTED",
                        "FAILED",
                        null,
                        null,
                        new Evidence(source, "NOT_SUBMITTED no native execution by the submission deadline"));
            } else {
                count("resubmitted");
                submitted(attempt, execution.submit(attempt.command())); // idempotent: same deterministic name
            }
            return;
        }
        if (found.lookupUnsupported()) {
            count("unsupported");
            ledger.record(
                    attempt,
                    "UNCERTAIN",
                    "UNKNOWN",
                    null,
                    null,
                    new Evidence("WORKER_LEDGER", "SUBMISSION_LEASE_EXPIRED"));
            return;
        }
        if (found.disposition() == Disposition.UNCERTAIN) {
            if (attempt.dbNow().isAfter(attempt.command().submissionDeadlineAt().plus(uncertainGrace))) {
                count("gave-up");
                ledger.recordSubmission(attempt, found, source);
            } else {
                ledger.retryLater(attempt);
            }
            return;
        }
        count(found.disposition() == Disposition.ACKNOWLEDGED ? "adopted" : "collision");
        ledger.recordSubmission(attempt, found, source);
    }

    /** RECONCILING (audit F-02): Atlas asked what an UNKNOWN attempt really is. */
    private void reconcile(Attempt attempt) {
        if (attempt.nativeId() != null) {
            Result result = observation.observe(
                    attempt.command(), attempt.nativeId(), "RECONCILING", attempt.cancelRequested());
            if (result.status() == Status.NO_CHANGE && "Unavailable".equals(result.nativeStatus())) {
                ledger.retryLater(attempt);
            } else if (result.status() == Status.NO_CHANGE) {
                ledger.record(
                        attempt,
                        "SUBMISSION_ACKNOWLEDGED",
                        "SUBMITTED",
                        attempt.nativeId(),
                        result.nativeStatus(),
                        new Evidence(observation.evidenceSource(), result.evidenceRef() + " (reconciled)"));
            } else {
                ledger.recordObservation(
                        attempt,
                        new Result(result.status(), result.nativeStatus(), result.evidenceRef() + " (reconciled)"),
                        observation.evidenceSource());
            }
            return;
        }
        Submission found = execution.lookup(attempt.command()).orElse(null);
        String source = execution.evidenceSource();
        if (found == null) {
            ledger.record(
                    attempt,
                    "SUBMISSION_REJECTED",
                    "FAILED",
                    null,
                    null,
                    new Evidence(source, "NOT_SUBMITTED (reconciled: no native execution)"));
        } else if (found.lookupUnsupported()) {
            ledger.record(
                    attempt,
                    "UNCERTAIN",
                    "UNKNOWN",
                    null,
                    null,
                    new Evidence("WORKER_LEDGER", "RECONCILE_UNSUPPORTED"));
        } else if (found.disposition() == Disposition.UNCERTAIN) {
            ledger.retryLater(attempt);
        } else {
            ledger.recordSubmission(
                    attempt,
                    new Submission(
                            found.disposition(),
                            found.nativeId(),
                            found.nativeStatus(),
                            found.evidenceRef() + " (reconciled)"),
                    source);
        }
    }

    private void count(String outcome) {
        meters.counter("atlas.worker.recoveries", "outcome", outcome).increment();
    }

    // ------------------------------------------------------------------ relay

    /** Kept for tests and single-step use. */
    void relay() {
        try {
            relayOnce();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean relayOnce() throws InterruptedException {
        List<Outbound> batch = ledger.claimOutbound(relayBatch);
        if (batch.isEmpty()) {
            return false;
        }
        List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>(batch.size());
        for (Outbound message : batch) {
            sends.add(kafka.send(message.topic(), message.key(), message.payload()));
        }
        long until = System.currentTimeMillis() + relayTimeoutMs;
        List<Outbound> delivered = new ArrayList<>(batch.size());
        int failed = 0;
        for (int i = 0; i < batch.size(); i++) {
            try {
                sends.get(i).get(Math.max(1, until - System.currentTimeMillis()), TimeUnit.MILLISECONDS);
                delivered.add(batch.get(i));
            } catch (ExecutionException | TimeoutException | org.apache.kafka.common.KafkaException error) {
                failed++;
            }
        }
        ledger.markPublished(delivered);
        meters.counter("atlas.worker.facts.published").increment(delivered.size());
        if (failed > 0) {
            meters.counter("atlas.worker.facts.delivery-failures").increment(failed);
            LOG.warn(
                    "Observation delivery pending for {} of {} outbox entries (Kafka unavailable?)",
                    failed,
                    batch.size());
            pause(1_000);
        }
        return true;
    }

    Instant lastAdvanceAt() {
        return Instant.ofEpochMilli(lastAdvance.get());
    }
}
