package io.metricsrollup.aggregator;

import static io.metricsrollup.TestData.BASE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.metricsrollup.IntegrationTestSupport;
import io.metricsrollup.TestData;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Criterion 5: samples up to 5 minutes behind the partition watermark count, older ones are dropped. */
@SpringBootTest
@DirtiesContext
class LateSampleIT extends IntegrationTestSupport {

    private static final String NAME = "late-it";

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registerContainers(registry, NAME);
    }

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    MeterRegistry meters;

    @Test
    void lateSamplesWithinToleranceUpdateTheirBucketOlderOnesAreDropped() {
        // All one series, so all on one partition, read in this order.
        TestData.send(KAFKA.getBootstrapServers(), NAME + ".raw", List.of(
                TestData.sample("late_test", "a", BASE.plusSeconds(600), 1),   // 12:10:00 sets the watermark
                TestData.sample("late_test", "a", BASE.plusSeconds(360), 2),   // 12:06:00 within 5m, kept
                TestData.sample("late_test", "a", BASE.plusSeconds(300), 8),   // 12:05:00 exactly 5m, kept
                TestData.sample("late_test", "a", BASE.plusSeconds(299), 4),   // 12:04:59 too late, dropped
                TestData.sample("late_test", "a", BASE.plusSeconds(601), 16))); // 12:10:01 after it, so we know when we are done

        await().atMost(Duration.ofSeconds(30)).until(() -> TestData.committedRecords(jdbc, NAME + ".raw") == 5);

        assertThat(jdbc.queryForList(
                "SELECT to_char(bucket_start AT TIME ZONE 'UTC', 'HH24:MI') FROM rollup_1m WHERE metric = 'late_test' ORDER BY 1",
                String.class)).containsExactly("12:05", "12:06", "12:10");
        assertThat(jdbc.queryForObject("SELECT sum(sum) FROM rollup_1m WHERE metric = 'late_test'", Double.class))
                .isEqualTo(27.0);
        assertThat(meters.counter("samples_dropped_late").count()).isEqualTo(1.0);
    }
}
