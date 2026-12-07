package io.metricsrollup.aggregator;

import static io.metricsrollup.TestData.BASE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.metricsrollup.IntegrationTestSupport;
import io.metricsrollup.TestData;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Criterion 3: one-minute rollups per series with count, sum, min and max. */
@SpringBootTest
@DirtiesContext
class RollupIT extends IntegrationTestSupport {

    private static final String NAME = "rollup-it";

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registerContainers(registry, NAME);
    }

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void samplesAreRolledUpPerSeriesAndMinute() {
        TestData.send(KAFKA.getBootstrapServers(), NAME + ".raw", List.of(
                TestData.sample("rollup_test", "a", BASE.plusSeconds(5), 10),
                TestData.sample("rollup_test", "a", BASE.plusSeconds(30), 4),
                TestData.sample("rollup_test", "a", BASE.plusSeconds(59), 7),
                TestData.sample("rollup_test", "a", BASE.plusSeconds(60), 1),
                TestData.sample("rollup_test", "b", BASE.plusSeconds(10), 3)));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(rows()).hasSize(3));

        assertThat(rows()).containsExactly(
                Map.of("series_key", "rollup_test|host=a|region=eu", "bucket", "2026-01-01T12:00:00Z",
                        "count", 3L, "sum", 21.0, "min", 4.0, "max", 10.0),
                Map.of("series_key", "rollup_test|host=a|region=eu", "bucket", "2026-01-01T12:01:00Z",
                        "count", 1L, "sum", 1.0, "min", 1.0, "max", 1.0),
                Map.of("series_key", "rollup_test|host=b|region=eu", "bucket", "2026-01-01T12:00:00Z",
                        "count", 1L, "sum", 3.0, "min", 3.0, "max", 3.0));
        assertThat(jdbc.queryForObject(
                "SELECT labels->>'host' FROM rollup_1m WHERE series_key = 'rollup_test|host=b|region=eu'", String.class))
                .isEqualTo("b");
    }

    private List<Map<String, Object>> rows() {
        return jdbc.query("""
                SELECT series_key, bucket_start, count, sum, min, max FROM rollup_1m
                WHERE metric = 'rollup_test' ORDER BY series_key, bucket_start
                """, (rs, i) -> Map.of(
                "series_key", rs.getString("series_key"),
                "bucket", rs.getTimestamp("bucket_start").toInstant().toString(),
                "count", rs.getLong("count"),
                "sum", rs.getDouble("sum"),
                "min", rs.getDouble("min"),
                "max", rs.getDouble("max")));
    }
}
