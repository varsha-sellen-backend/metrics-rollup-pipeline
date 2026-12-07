package io.metricsrollup.api;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.metricsrollup.IntegrationTestSupport;
import java.sql.Timestamp;
import java.time.Instant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

/** Criterion 8: GET /series with 1m and 5m steps, a limit, and RFC 7807 errors. */
@SpringBootTest(properties = "pipeline.aggregator.enabled=false")
@AutoConfigureMockMvc
@DirtiesContext
class SeriesQueryIT extends IntegrationTestSupport {

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registerContainers(registry, "query-it");
    }

    @Autowired
    MockMvc mvc;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void rollups() {
        jdbc.update("DELETE FROM rollup_1m WHERE metric = 'query_test'");
        // host a: one row per minute from 12:00 to 12:06, value pattern count=2, sum=2*m, min=m, max=m+1
        for (int m = 0; m <= 6; m++) {
            insert("a", "2026-01-01T12:0" + m + ":00Z", 2, 2.0 * m, m, m + 1);
        }
        insert("b", "2026-01-01T12:00:00Z", 1, 10, 10, 10);
        insert("a", "2026-01-01T13:00:00Z", 1, 99, 99, 99); // outside the queried range
    }

    @Test
    void returnsOneMinuteBucketsWithAverageComputedOnRead() throws Exception {
        mvc.perform(get("/series").param("metric", "query_test")
                        .param("from", "2026-01-01T12:00:00Z").param("to", "2026-01-01T12:07:00Z").param("step", "1m"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.series.length()").value(2))
                .andExpect(jsonPath("$.series[0].seriesKey").value("query_test|host=a|region=eu"))
                .andExpect(jsonPath("$.series[0].labels.host").value("a"))
                .andExpect(jsonPath("$.series[0].points.length()").value(7))
                .andExpect(jsonPath("$.series[0].points[3].bucket").value("2026-01-01T12:03:00Z"))
                .andExpect(jsonPath("$.series[0].points[3].count").value(2))
                .andExpect(jsonPath("$.series[0].points[3].sum").value(6.0))
                .andExpect(jsonPath("$.series[0].points[3].avg").value(3.0))
                .andExpect(jsonPath("$.series[1].points.length()").value(1))
                .andExpect(jsonPath("$.truncated").value(false));
    }

    @Test
    void fiveMinuteBucketsAreMergedFromOneMinuteRows() throws Exception {
        mvc.perform(get("/series").param("metric", "query_test")
                        .param("from", "2026-01-01T12:00:00Z").param("to", "2026-01-01T12:10:00Z").param("step", "5m"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.series[0].points.length()").value(2))
                // 12:00-12:04: counts 5*2, sums 2*(0+1+2+3+4)=20, min 0, max 5
                .andExpect(jsonPath("$.series[0].points[0].bucket").value("2026-01-01T12:00:00Z"))
                .andExpect(jsonPath("$.series[0].points[0].count").value(10))
                .andExpect(jsonPath("$.series[0].points[0].sum").value(20.0))
                .andExpect(jsonPath("$.series[0].points[0].min").value(0.0))
                .andExpect(jsonPath("$.series[0].points[0].max").value(5.0))
                .andExpect(jsonPath("$.series[0].points[0].avg").value(2.0))
                // 12:05-12:06: counts 4, sums 22, min 5, max 7
                .andExpect(jsonPath("$.series[0].points[1].bucket").value("2026-01-01T12:05:00Z"))
                .andExpect(jsonPath("$.series[0].points[1].count").value(4))
                .andExpect(jsonPath("$.series[0].points[1].sum").value(22.0))
                .andExpect(jsonPath("$.series[0].points[1].max").value(7.0));
    }

    @Test
    void limitCapsTheNumberOfPointsAndSaysSo() throws Exception {
        mvc.perform(get("/series").param("metric", "query_test")
                        .param("from", "2026-01-01T12:00:00Z").param("to", "2026-01-01T12:07:00Z")
                        .param("step", "1m").param("limit", "3"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.series[0].points.length()").value(3))
                .andExpect(jsonPath("$.truncated").value(true));
    }

    @Test
    void fromMustBeBeforeTo() throws Exception {
        expectProblem("2026-01-01T12:00:00Z", "2026-01-01T12:00:00Z", "1m", "from must be before to");
    }

    @Test
    void rangeIsAtMostOneDay() throws Exception {
        expectProblem("2026-01-01T00:00:00Z", "2026-01-02T00:00:01Z", "1m", "range must be at most 24 hours");
    }

    @Test
    void unknownStepIsRejected() throws Exception {
        expectProblem("2026-01-01T12:00:00Z", "2026-01-01T13:00:00Z", "10m", "step must be 1m or 5m");
    }

    @Test
    void limitOutOfBoundsIsRejected() throws Exception {
        mvc.perform(get("/series").param("metric", "query_test").param("from", "2026-01-01T12:00:00Z")
                        .param("to", "2026-01-01T13:00:00Z").param("step", "1m").param("limit", "10001"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.detail").value("limit must be between 1 and 10000"));
    }

    @Test
    void badTimestampIsAProblemResponse() throws Exception {
        mvc.perform(get("/series").param("metric", "query_test").param("from", "yesterday")
                        .param("to", "2026-01-01T13:00:00Z").param("step", "1m"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400));
    }

    @Test
    void missingMetricIsAProblemResponse() throws Exception {
        mvc.perform(get("/series").param("from", "2026-01-01T12:00:00Z").param("to", "2026-01-01T13:00:00Z"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.detail", containsString("metric")));
    }

    private void expectProblem(String from, String to, String step, String detail) throws Exception {
        mvc.perform(get("/series").param("metric", "query_test").param("from", from).param("to", to).param("step", step))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.title").value("Invalid query"))
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.detail").value(detail));
    }

    private void insert(String host, String bucket, long count, double sum, double min, double max) {
        jdbc.update("""
                INSERT INTO rollup_1m (series_key, metric, labels, bucket_start, count, sum, min, max)
                VALUES (?, 'query_test', ?::jsonb, ?, ?, ?, ?, ?)
                """, "query_test|host=" + host + "|region=eu", "{\"host\":\"" + host + "\",\"region\":\"eu\"}",
                Timestamp.from(Instant.parse(bucket)), count, sum, min, max);
    }
}
