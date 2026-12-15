package io.atlas.platform.runtime;

import io.atlas.platform.contracts.NativeExecutionAdapter;
import io.atlas.platform.contracts.NativeObservationAdapter;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;

final class WorkerTasks {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerTasks.class);
    private final WorkerLedger ledger;
    private final NativeExecutionAdapter execution;
    private final NativeObservationAdapter observation;
    private final KafkaTemplate<String, String> kafka;

    WorkerTasks(WorkerLedger ledger, NativeExecutionAdapter execution, NativeObservationAdapter observation,
            KafkaTemplate<String, String> kafka) {
        this.ledger = ledger;
        this.execution = execution;
        this.observation = observation;
        this.kafka = kafka;
    }

    @Scheduled(fixedDelay = 200)
    void advance() {
        ledger.claim().ifPresent(attempt -> {
            if ("PENDING".equals(attempt.state())) {
                ledger.recordSubmission(attempt, execution.submit(attempt.command()), execution.evidenceSource());
            } else {
                ledger.recordObservation(attempt, observation.observe(
                        attempt.command(), attempt.nativeId(), attempt.state(), attempt.cancelRequested()),
                        observation.evidenceSource());
            }
        });
    }

    @Scheduled(fixedDelay = 200)
    void relay() {
        ledger.claimOutbound().ifPresent(message -> {
            try {
                kafka.send(message.topic(), message.key(), message.payload()).get(5, TimeUnit.SECONDS);
                ledger.markPublished(message);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException | org.apache.kafka.common.KafkaException error) {
                LOG.warn("Observation delivery pending for outbox entry {} ({})", message.id(),
                        error.getClass().getSimpleName());
            }
        });
    }
}
