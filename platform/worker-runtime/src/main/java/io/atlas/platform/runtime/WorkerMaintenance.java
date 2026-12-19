package io.atlas.platform.runtime;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Housekeeping around the engine:
 *
 * <ul>
 *   <li>retention (audit F-06): every hour, delete finished rows older than {@code retention-days};
 *   <li>ledger gauges (audit F-09): attempts by state, outbox backlog and age, oldest due attempt, quarantine;
 *   <li>health (audit F-08): {@code workerLoops} is DOWN when the engine stopped making rounds, so the liveness
 *       probe restarts a hung agent.
 * </ul>
 */
final class WorkerMaintenance implements HealthIndicator {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerMaintenance.class);
    private static final String[] STATES = {
        "PENDING",
        "DISPATCHING",
        "SUBMITTED",
        "RUNNING",
        "RECONCILING",
        "SUCCEEDED",
        "FAILED",
        "TIMED_OUT",
        "CANCELLED",
        "UNKNOWN"
    };
    private final WorkerLedger ledger;
    private final WorkerTasks tasks;
    private final JdbcTemplate jdbc;
    private final int retentionDays;
    private final Duration stale;
    private final Map<String, AtomicLong> byState = new ConcurrentHashMap<>();
    private final AtomicLong backlog = new AtomicLong();
    private final AtomicLong backlogAgeSeconds = new AtomicLong();
    private final AtomicLong oldestDueSeconds = new AtomicLong();
    private final AtomicLong quarantined = new AtomicLong();

    WorkerMaintenance(
            WorkerLedger ledger,
            WorkerTasks tasks,
            JdbcTemplate jdbc,
            org.springframework.beans.factory.ObjectProvider<MeterRegistry> registry,
            @Value("${atlas.worker.retention-days:14}") int retentionDays,
            @Value("${atlas.worker.stale-loop-seconds:60}") long staleSeconds) {
        this.ledger = ledger;
        this.tasks = tasks;
        this.jdbc = jdbc;
        this.retentionDays = retentionDays;
        this.stale = Duration.ofSeconds(Math.max(10, staleSeconds));
        MeterRegistry meters = registry.getIfAvailable(() -> io.micrometer.core.instrument.Metrics.globalRegistry);
        for (String state : STATES) {
            AtomicLong value = byState.computeIfAbsent(state, key -> new AtomicLong());
            Gauge.builder("atlas.ledger.attempts", value, AtomicLong::get)
                    .tag("state", state)
                    .register(meters);
        }
        Gauge.builder("atlas.ledger.outbox.backlog", backlog, AtomicLong::get).register(meters);
        Gauge.builder("atlas.ledger.outbox.oldest.seconds", backlogAgeSeconds, AtomicLong::get)
                .register(meters);
        Gauge.builder("atlas.ledger.due.oldest.seconds", oldestDueSeconds, AtomicLong::get)
                .register(meters);
        Gauge.builder("atlas.ledger.quarantined", quarantined, AtomicLong::get).register(meters);
    }

    @Scheduled(initialDelay = 5_000, fixedDelayString = "${atlas.worker.metrics-interval-ms:15000}")
    void refresh() {
        try {
            byState.values().forEach(value -> value.set(0));
            jdbc.query("SELECT state, count(*) FROM attempt_intent GROUP BY state", row -> {
                byState.computeIfAbsent(row.getString(1), key -> new AtomicLong())
                        .set(row.getLong(2));
            });
            jdbc.query("""
                    SELECT count(*), coalesce(extract(epoch FROM now() - min(a.updated_at)), 0)
                    FROM observation_outbox o JOIN attempt_intent a ON a.id = o.attempt_id
                    WHERE o.published_at IS NULL
                    """, row -> {
                backlog.set(row.getLong(1));
                backlogAgeSeconds.set(row.getLong(2));
            });
            Long due = jdbc.queryForObject("""
                    SELECT coalesce(extract(epoch FROM now() - min(available_at)), 0)::bigint FROM attempt_intent
                    WHERE state IN ('PENDING', 'DISPATCHING', 'RECONCILING') AND available_at <= now()
                    """, Long.class);
            oldestDueSeconds.set(due == null ? 0 : due);
            Long count = jdbc.queryForObject("SELECT count(*) FROM command_quarantine", Long.class);
            quarantined.set(count == null ? 0 : count);
        } catch (RuntimeException error) {
            LOG.warn("Ledger metrics not refreshed ({})", error.getClass().getSimpleName());
        }
    }

    @Scheduled(initialDelay = 60_000, fixedDelayString = "${atlas.worker.retention-interval-ms:3600000}")
    void purge() {
        if (retentionDays <= 0) {
            return;
        }
        try {
            var deleted = ledger.purge(retentionDays, 5_000);
            if (deleted.values().stream().mapToInt(Integer::intValue).sum() > 0) {
                LOG.info("Ledger retention ({} days): deleted {}", retentionDays, deleted);
            }
        } catch (RuntimeException error) {
            LOG.warn("Ledger retention failed ({}: {})", error.getClass().getSimpleName(), error.getMessage());
        }
    }

    @Override
    public Health health() {
        return tasks.healthy(stale)
                ? Health.up().withDetail("loops", tasks.loopAges()).build()
                : Health.down()
                        .withDetail("loops", "stalled: " + tasks.loopAges())
                        .build();
    }

    boolean loopsHealthy() {
        return tasks.healthy(stale);
    }

    String loopAges() {
        return tasks.loopAges();
    }
}
