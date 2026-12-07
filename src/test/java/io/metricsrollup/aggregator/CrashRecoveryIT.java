package io.metricsrollup.aggregator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.metricsrollup.IntegrationTestSupport;
import io.metricsrollup.MetricsRollupApplication;
import io.metricsrollup.TestData;
import io.metricsrollup.sample.Sample;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * Criterion 4: offsets live in the same database transaction as the rollups.
 *
 * <p>Instance A fails one batch after writing rollups but before commit, then is stopped.
 * Instance B starts with a brand new consumer group, so Kafka has no committed offsets for it and
 * would replay everything from the start. Totals must still be exact: not lost, not doubled.
 */
class CrashRecoveryIT extends IntegrationTestSupport {

    private static final String NAME = "crash-it";
    private static final String TOPIC = NAME + ".raw";
    private static final AtomicInteger FAULTS = new AtomicInteger();

    @Configuration
    static class FailThirdBatchOnce {
        @Bean
        BatchFaultInjector faultInjector() {
            AtomicInteger batches = new AtomicInteger();
            return () -> {
                if (batches.incrementAndGet() == 3) {
                    FAULTS.incrementAndGet();
                    throw new IllegalStateException("simulated crash before commit");
                }
            };
        }
    }

    @Test
    void restartGivesExactlyTheSameTotals() {
        JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()));
        List<Sample> first = TestData.samples("crash_test", 20, 1500, 0);
        List<Sample> second = TestData.samples("crash_test", 20, 1500, 1500);
        List<Sample> all = new ArrayList<>(first);
        all.addAll(second);

        TestData.send(KAFKA.getBootstrapServers(), TOPIC, first);
        try (ConfigurableApplicationContext a = start(FailThirdBatchOnce.class, "crash-group-a")) {
            await().atMost(Duration.ofSeconds(60)).until(() -> TestData.committedRecords(jdbc, TOPIC) == 1500);
        }
        assertThat(FAULTS.get()).as("the fault injector fired").isEqualTo(1);

        TestData.send(KAFKA.getBootstrapServers(), TOPIC, second);
        try (ConfigurableApplicationContext b = start(null, "crash-group-b")) {
            await().atMost(Duration.ofSeconds(60)).until(() -> TestData.committedRecords(jdbc, TOPIC) == 3000);
            // Give B a moment to (wrongly) process anything twice before we compare.
            await().pollDelay(Duration.ofSeconds(2)).until(() -> true);
        }

        assertThat(TestData.storedTotals(jdbc, "crash_test")).isEqualTo(TestData.expectedTotals(all));
    }

    private static ConfigurableApplicationContext start(Class<?> extraConfig, String groupId) {
        var builder = extraConfig == null
                ? new SpringApplicationBuilder(MetricsRollupApplication.class)
                : new SpringApplicationBuilder(MetricsRollupApplication.class, extraConfig);
        List<String> args = new ArrayList<>(List.of(containerArgs(NAME, groupId)));
        args.add("--spring.kafka.consumer.max-poll-records=100");
        return builder.run(args.toArray(String[]::new));
    }
}
