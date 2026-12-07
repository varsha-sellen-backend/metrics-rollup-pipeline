package io.metricsrollup.aggregator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.metricsrollup.IntegrationTestSupport;
import io.metricsrollup.MetricsRollupApplication;
import io.metricsrollup.TestData;
import io.metricsrollup.sample.Sample;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * Criterion 7: two instances in one consumer group give the same totals as one.
 * Instance B joins while A is working, which forces a rebalance mid-run.
 */
class ScalingIT extends IntegrationTestSupport {

    private static final String NAME = "scaling-it";
    private static final String TOPIC = NAME + ".raw";

    @Test
    void twoInstancesGiveExactlyTheExpectedTotals() {
        JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()));
        List<Sample> first = TestData.samples("scaling_test", 50, 5000, 0);
        List<Sample> second = TestData.samples("scaling_test", 50, 5000, 5000);
        List<Sample> all = new ArrayList<>(first);
        all.addAll(second);

        TestData.send(KAFKA.getBootstrapServers(), TOPIC, first);
        try (ConfigurableApplicationContext a = start()) {
            await().atMost(Duration.ofSeconds(60)).until(() -> TestData.committedRecords(jdbc, TOPIC) > 0);
            try (ConfigurableApplicationContext b = start()) {
                // Wait for the rebalance to finish: both instances own some partitions.
                await().atMost(Duration.ofSeconds(60)).until(() ->
                        assigned(a) > 0 && assigned(b) > 0 && assigned(a) + assigned(b) == 6);
                TestData.send(KAFKA.getBootstrapServers(), TOPIC, second);
                await().atMost(Duration.ofSeconds(90)).until(() -> TestData.committedRecords(jdbc, TOPIC) == 10_000);

                assertThat(ingested(a)).as("instance A did work").isPositive();
                assertThat(ingested(b)).as("instance B did work").isPositive();
                assertThat(ingested(a) + ingested(b)).isGreaterThanOrEqualTo(10_000);
            }
        }

        assertThat(TestData.storedTotals(jdbc, "scaling_test")).isEqualTo(TestData.expectedTotals(all));
    }

    private static double ingested(ConfigurableApplicationContext context) {
        return context.getBean(MeterRegistry.class).get("samples_ingested").counter().count();
    }

    private static int assigned(ConfigurableApplicationContext context) {
        var container = context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("rollup-aggregator");
        var partitions = container == null ? null : container.getAssignedPartitions();
        return partitions == null ? 0 : partitions.size();
    }

    private static ConfigurableApplicationContext start() {
        List<String> args = new ArrayList<>(List.of(containerArgs(NAME, "scaling-group")));
        args.add("--spring.kafka.consumer.max-poll-records=200");
        return new SpringApplicationBuilder(MetricsRollupApplication.class).run(args.toArray(String[]::new));
    }
}
