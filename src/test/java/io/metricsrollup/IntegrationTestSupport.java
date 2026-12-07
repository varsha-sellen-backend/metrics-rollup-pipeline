package io.metricsrollup;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Starts one Kafka and one PostgreSQL container for the whole test run.
 * Each test class uses its own topic names, so classes do not see each
 * other's messages.
 */
public abstract class IntegrationTestSupport {

    protected static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.8.0");
    protected static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    static {
        KAFKA.start();
        POSTGRES.start();
    }

    protected static void registerContainers(DynamicPropertyRegistry registry, String testName) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("pipeline.raw-topic", () -> testName + ".raw");
        registry.add("pipeline.dlq-topic", () -> testName + ".dlq");
        registry.add("spring.kafka.consumer.group-id", () -> testName + "-group");
    }

    /** Same settings as {@link #registerContainers}, as command-line style args for SpringApplicationBuilder. */
    protected static String[] containerArgs(String testName, String groupId) {
        return new String[] {
            "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
            "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
            "--spring.datasource.username=" + POSTGRES.getUsername(),
            "--spring.datasource.password=" + POSTGRES.getPassword(),
            "--pipeline.raw-topic=" + testName + ".raw",
            "--pipeline.dlq-topic=" + testName + ".dlq",
            "--spring.kafka.consumer.group-id=" + groupId,
            "--server.port=0"
        };
    }
}
