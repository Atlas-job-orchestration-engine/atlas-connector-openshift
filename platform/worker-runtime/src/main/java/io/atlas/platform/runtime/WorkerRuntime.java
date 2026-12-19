package io.atlas.platform.runtime;

import io.atlas.platform.contracts.NativeHealthProbe;
import io.atlas.platform.contracts.WorkerRoute;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.util.backoff.FixedBackOff;

/**
 * The shared worker runtime a connector imports. The connector supplies beans for: {@link WorkerRoute},
 * {@code NativeExecutionAdapter}, {@code NativeObservationAdapter}, {@code CommandAdmission} and,
 * optionally, {@link NativeHealthProbe}. Nothing here knows a platform.
 */
@Configuration(proxyBeanMethods = false)
@EnableKafka
@EnableScheduling
@Import({CommandListener.class, WorkerLedger.class, WorkerTasks.class})
public class WorkerRuntime {
    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        var errorHandler = new DefaultErrorHandler(new FixedBackOff(1_000, FixedBackOff.UNLIMITED_ATTEMPTS));
        errorHandler.setAckAfterHandle(false);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    /** Health contributor {@code workerLoops} (in the liveness group), ledger gauges and retention. */
    @Bean("workerLoops")
    WorkerMaintenance workerMaintenance(
            WorkerLedger ledger,
            WorkerTasks tasks,
            JdbcTemplate jdbc,
            ObjectProvider<io.micrometer.core.instrument.MeterRegistry> meters,
            @Value("${atlas.worker.retention-days:14}") int retentionDays,
            @Value("${atlas.worker.stale-loop-seconds:60}") long staleSeconds) {
        return new WorkerMaintenance(ledger, tasks, jdbc, meters, retentionDays, staleSeconds);
    }

    @Bean
    @ConditionalOnProperty(name = "atlas.worker.heartbeat.enabled", havingValue = "true")
    WorkerHeartbeat workerHeartbeat(
            JdbcTemplate jdbc,
            KafkaTemplate<String, String> kafka,
            WorkerRoute route,
            ObjectProvider<NativeHealthProbe> probe,
            ObjectProvider<WorkerMaintenance> loops,
            @Value("${atlas.worker.observation-topic}") String topic,
            @Value("${atlas.worker.target-ref:}") String targetRef,
            @Value("${atlas.worker.version:0.1.0-SNAPSHOT}") String version) {
        return new WorkerHeartbeat(jdbc, kafka, route, probe, loops, topic, targetRef, version);
    }
}
