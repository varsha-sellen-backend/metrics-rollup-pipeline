package io.metricsrollup.aggregator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.metricsrollup.IntegrationTestSupport;
import io.metricsrollup.TestData;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Criterion 6: with a slow database the consumer slows down instead of buffering.
 * Every insert into rollup_1m sleeps 10 ms. We check that no batch is larger than
 * max.poll.records, that the backlog shows up as Kafka lag, and that nothing is lost.
 */
@SpringBootTest(properties = "spring.kafka.consumer.max-poll-records=100")
@DirtiesContext
class BackpressureIT extends IntegrationTestSupport {

    private static final String NAME = "backpressure-it";

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registerContainers(registry, NAME);
    }

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    MeterRegistry meters;

    @BeforeEach
    void slowDownTheDatabase() {
        jdbc.execute("""
                CREATE OR REPLACE FUNCTION slow_insert() RETURNS trigger AS $$
                BEGIN PERFORM pg_sleep(0.01); RETURN NEW; END $$ LANGUAGE plpgsql
                """);
        jdbc.execute("CREATE TRIGGER slow_rollup BEFORE INSERT ON rollup_1m FOR EACH ROW EXECUTE FUNCTION slow_insert()");
    }

    @AfterEach
    void restoreTheDatabase() {
        jdbc.execute("DROP TRIGGER IF EXISTS slow_rollup ON rollup_1m");
    }

    @Test
    void aSlowDatabaseSlowsTheConsumerWithoutLosingSamples() {
        var samples = TestData.samples("backpressure_test", 20, 3000, 0);
        TestData.send(KAFKA.getBootstrapServers(), NAME + ".raw", samples);

        AtomicReference<Double> maxLagSeen = new AtomicReference<>(0.0);
        await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofMillis(200)).until(() -> {
            for (Gauge lag : meters.find("kafka.consumer.fetch.manager.records.lag.max").gauges()) {
                if (Double.isFinite(lag.value())) {
                    maxLagSeen.accumulateAndGet(lag.value(), Math::max);
                }
            }
            return TestData.committedRecords(jdbc, NAME + ".raw") == 3000;
        });

        assertThat(meters.get("rollup_batch_records").summary().max())
                .as("largest batch held in memory").isLessThanOrEqualTo(100);
        assertThat(maxLagSeen.get()).as("backlog waited in Kafka").isGreaterThan(100);
        assertThat(TestData.storedTotals(jdbc, "backpressure_test")).isEqualTo(TestData.expectedTotals(samples));
    }
}
