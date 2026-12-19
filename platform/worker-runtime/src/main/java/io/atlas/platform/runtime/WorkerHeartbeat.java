package io.atlas.platform.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.atlas.platform.contracts.ConnectorHeartbeat;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.NativeHealthProbe;
import io.atlas.platform.contracts.WorkerRoute;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Optional (atlas.worker.heartbeat.enabled=true): every interval, publish a {@link ConnectorHeartbeat}
 * on the worker's observation topic. Best effort, not through the outbox: a lost beat is replaced
 * by the next one, and Atlas only needs the latest.
 */
final class WorkerHeartbeat {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerHeartbeat.class);
    private final ObjectMapper mapper = ContractJson.mapper();
    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final WorkerRoute route;
    private final ObjectProvider<NativeHealthProbe> probe;
    private final ObjectProvider<WorkerMaintenance> loops;
    private final String topic;
    private final String targetRef;
    private final String version;
    private final String instanceId = UUID.randomUUID().toString();
    private final Instant startedAt = Instant.now();
    private final AtomicLong beats = new AtomicLong();

    WorkerHeartbeat(
            JdbcTemplate jdbc,
            KafkaTemplate<String, String> kafka,
            WorkerRoute route,
            ObjectProvider<NativeHealthProbe> probe,
            ObjectProvider<WorkerMaintenance> loops,
            @Value("${atlas.worker.observation-topic}") String topic,
            @Value("${atlas.worker.target-ref:}") String targetRef,
            @Value("${atlas.worker.version:0.1.0-SNAPSHOT}") String version) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.route = route;
        this.probe = probe;
        this.loops = loops;
        this.topic = topic;
        this.targetRef = targetRef;
        this.version = version;
    }

    @Scheduled(initialDelay = 3_000, fixedDelayString = "${atlas.worker.heartbeat.interval-ms:15000}")
    void beat() {
        try {
            var health = probe.getIfAvailable(() -> () -> new NativeHealthProbe.Health(true, "no native probe"))
                    .check();
            WorkerMaintenance engine = loops.getIfAvailable();
            if (engine != null && !engine.loopsHealthy()) { // watchdog: a hung loop must not look healthy
                health = new NativeHealthProbe.Health(false, "worker loop stalled: " + engine.loopAges());
            }
            Map<String, Long> states = new LinkedHashMap<>();
            jdbc.query("SELECT state, count(*) FROM attempt_intent GROUP BY state ORDER BY state", row -> {
                states.put(row.getString(1), row.getLong(2));
            });
            Long backlog = jdbc.queryForObject(
                    "SELECT count(*) FROM observation_outbox WHERE published_at IS NULL", Long.class);
            Long quarantined = jdbc.queryForObject("SELECT count(*) FROM command_quarantine", Long.class);
            var beat = new ConnectorHeartbeat(
                    1,
                    UUID.randomUUID().toString(),
                    ConnectorHeartbeat.TYPE,
                    Instant.now(),
                    route.connectorType(),
                    route.workerId(),
                    route.jobType(),
                    route.routeVersion(),
                    targetRef,
                    version,
                    instanceId,
                    startedAt,
                    beats.incrementAndGet(),
                    health.ok() ? "OK" : "DEGRADED",
                    health.detail(),
                    states,
                    backlog == null ? 0 : backlog,
                    quarantined == null ? 0 : quarantined);
            kafka.send(topic, "worker:" + route.workerId(), mapper.writeValueAsString(beat));
        } catch (Exception error) {
            LOG.warn("Heartbeat not sent ({})", error.getClass().getSimpleName());
        }
    }
}
