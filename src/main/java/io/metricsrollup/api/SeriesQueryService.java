package io.metricsrollup.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.UncheckedIOException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

@Service
class SeriesQueryService {

    static final Map<String, Duration> STEPS = Map.of("1m", Duration.ofMinutes(1), "5m", Duration.ofMinutes(5));

    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;

    SeriesQueryService(JdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    /**
     * Buckets in [from, to). For 5m the 1m rows are merged in SQL: counts and sums add up,
     * min of mins, max of maxes. That is why averages are never stored: they cannot be merged.
     * One extra row is fetched to know whether the limit cut the result.
     */
    SeriesResponse query(String metric, Instant from, Instant to, String step, int limit) {
        String sql = """
                SELECT series_key, min(labels::text) AS labels,
                       date_bin(?::interval, bucket_start, TIMESTAMPTZ '2000-01-01 00:00:00+00') AS bucket,
                       sum(count) AS count, sum(sum) AS sum, min(min) AS min, max(max) AS max
                FROM rollup_1m
                WHERE metric = ? AND bucket_start >= ? AND bucket_start < ?
                GROUP BY series_key, bucket
                ORDER BY series_key, bucket
                LIMIT ?
                """;
        Map<String, SeriesResponse.Series> series = new LinkedHashMap<>();
        int[] rows = {0};
        jdbc.query(sql, rs -> {
            if (++rows[0] > limit) {
                return;
            }
            String key = rs.getString("series_key");
            String labelsJson = rs.getString("labels");
            series.computeIfAbsent(key, k -> new SeriesResponse.Series(k, labels(labelsJson), new ArrayList<>()))
                    .points().add(SeriesResponse.Point.of(rs.getTimestamp("bucket").toInstant(),
                            rs.getLong("count"), rs.getDouble("sum"), rs.getDouble("min"), rs.getDouble("max")));
        }, STEPS.get(step).toMinutes() + " minutes", metric, Timestamp.from(from), Timestamp.from(to), limit + 1);
        return new SeriesResponse(metric, step, from, to, rows[0] > limit, List.copyOf(series.values()));
    }

    private Map<String, String> labels(String json) {
        try {
            return mapper.readValue(json, new TypeReference<>() { });
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
