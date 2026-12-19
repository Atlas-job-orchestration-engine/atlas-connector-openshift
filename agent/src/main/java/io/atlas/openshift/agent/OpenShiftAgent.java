package io.atlas.openshift.agent;

import io.atlas.openshift.adapter.OpenShiftJobAdapter;
import io.atlas.openshift.adapter.OpenShiftTarget;
import io.atlas.platform.containerjobs.CatalogAdmission;
import io.atlas.platform.containerjobs.ContainerJobCatalog;
import io.atlas.platform.contracts.WorkerRoute;
import io.atlas.platform.runtime.WorkerRuntime;
import io.atlas.platform.testkit.SimulatedProvider;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import java.time.Clock;
import java.time.Duration;
import java.util.Set;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Profile;

/**
 * The OpenShift agent: one deployment per namespace ("lane"), inside that namespace. It reads its
 * own command topic, runs registered job definitions as Kubernetes Jobs, and publishes observations
 * and heartbeats on its own observation topic. Outbound connections only: Kafka, its ledger
 * database and the Kubernetes API (in-cluster service account limited to this namespace).
 */
@SpringBootApplication
@Import(WorkerRuntime.class)
@EnableConfigurationProperties(OpenShiftAgent.AgentProperties.class)
public class OpenShiftAgent {
    public static final String CONNECTOR_TYPE = "OPENSHIFT";
    /** Same job type as every container agent: the shared catalog defines what runs, the connector where. */
    public static final String JOB_TYPE = "CONTAINER_JOB";

    public static void main(String[] args) {
        SpringApplication.run(OpenShiftAgent.class, args);
    }

    @ConfigurationProperties("atlas.openshift")
    public record AgentProperties(
            String lane,
            String namespace,
            String targetRef,
            Integer targetVersion,
            Set<String> tenants,
            Set<String> applications,
            String context,
            Integer imagePullGraceSeconds,
            String definitionsFile,
            String imageRegistry,
            boolean requireDigest,
            Long jobRunAsUser,
            Integer jobTtlSeconds) {
        /**
         * The shared catalog files (comma-separated), read as plain YAML, never as Spring configuration:
         * shell text like ${CODE:-3} must reach the container verbatim.
         */
        ContainerJobCatalog catalog() {
            return ContainerJobCatalog.load(ContainerJobCatalog.paths(definitionsFile), imageRegistry, requireDigest);
        }

        OpenShiftTarget target() {
            return new OpenShiftTarget(
                    targetRef == null ? lane : targetRef,
                    targetVersion == null ? 1 : targetVersion,
                    namespace,
                    tenants,
                    applications,
                    jobRunAsUser,
                    jobTtlSeconds);
        }
    }

    @Bean
    WorkerRoute workerRoute(AgentProperties properties) {
        return WorkerRoute.of(CONNECTOR_TYPE, properties.lane(), JOB_TYPE);
    }

    // ------------------------------------------------------------------ native (default)

    @Bean(destroyMethod = "close")
    @Profile("!local-simulator")
    KubernetesClient kubernetesClient(AgentProperties properties) {
        // In a pod: the mounted service-account token. On a laptop: kubeconfig, pinned to the given context.
        Config config = properties.context() == null || properties.context().isBlank()
                ? Config.autoConfigure(null)
                : Config.autoConfigure(properties.context());
        config.setNamespace(properties.namespace());
        config.setRequestTimeout(10_000);
        config.setConnectionTimeout(5_000);
        config.setRequestRetryBackoffLimit(0); // no hidden retry of an unsafe create (UCS §6)
        return new KubernetesClientBuilder().withConfig(config).build();
    }

    @Bean
    @Profile("!local-simulator")
    ContainerJobCatalog jobCatalog(AgentProperties properties) {
        return properties.catalog();
    }

    @Bean
    @Profile("!local-simulator")
    OpenShiftJobAdapter openShiftJobAdapter(
            KubernetesClient client, AgentProperties properties, ContainerJobCatalog catalog) {
        return new OpenShiftJobAdapter(
                client,
                properties.target(),
                catalog,
                Duration.ofSeconds(
                        properties.imagePullGraceSeconds() == null ? 120 : properties.imagePullGraceSeconds()),
                Clock.systemUTC());
    }

    @Bean
    @Profile("!local-simulator")
    CatalogAdmission catalogAdmission(AgentProperties properties, ContainerJobCatalog catalog) {
        return new CatalogAdmission(properties.target().scope(), catalog);
    }

    // ------------------------------------------------------------------ simulator (conformance without a cluster)

    @Bean
    @Profile("local-simulator")
    SimulatedProvider simulatedProvider() {
        return new SimulatedProvider();
    }
}
