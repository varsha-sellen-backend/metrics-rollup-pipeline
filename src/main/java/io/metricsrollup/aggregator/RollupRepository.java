package io.metricsrollup.aggregator;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.UncheckedIOException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
class RollupRepository {

    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;

    RollupRepository(JdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    /** Stored progress for every partition of a topic, used to seek when partitions are assigned. */
    Map<Integer, Long> nextOffsets(String topic) {
        Map<Integer, Long> offsets = new HashMap<>();
        jdbc.query("SELECT partition, next_offset FROM consumer_offsets WHERE topic = ?",
                rs -> {
                    offsets.put(rs.getInt("partition"), rs.getLong("next_offset"));
                }, topic);
        return offsets;
    }

    /**
     * Locks the offset rows of the given partitions for the rest of the transaction, creating them
     * if needed. Two consumers can never apply the same partition at the same time: the second one
     * waits here and then sees the first one's progress.
     */
    Map<Integer, PartitionState> lockPartitions(String topic, Collection<Integer> partitions) {
        List<Integer> sorted = partitions.stream().sorted().toList();
        jdbc.batchUpdate("""
                INSERT INTO consumer_offsets (topic, partition, next_offset, watermark)
                VALUES (?, ?, 0, NULL) ON CONFLICT DO NOTHING
                """, sorted, sorted.size(), (ps, partition) -> {
            ps.setString(1, topic);
            ps.setInt(2, partition);
        });
        Map<Integer, PartitionState> states = new HashMap<>();
        for (int partition : sorted) {
            PartitionState state = jdbc.queryForObject("""
                    SELECT next_offset, watermark FROM consumer_offsets
                    WHERE topic = ? AND partition = ? FOR UPDATE
                    """, (rs, i) -> {
                Timestamp watermark = rs.getTimestamp("watermark");
                return new PartitionState(partition, rs.getLong("next_offset"),
                        watermark == null ? null : watermark.toInstant());
            }, topic, partition);
            states.put(partition, state);
        }
        return states;
    }

    void saveProgress(String topic, Collection<PartitionState> states) {
        List<PartitionState> list = new ArrayList<>(states);
        jdbc.batchUpdate("""
                UPDATE consumer_offsets SET next_offset = ?, watermark = ?
                WHERE topic = ? AND partition = ?
                """, list, list.size(), (ps, s) -> {
            ps.setLong(1, s.nextOffset());
            ps.setTimestamp(2, s.watermark() == null ? null : Timestamp.from(s.watermark()));
            ps.setString(3, topic);
            ps.setInt(4, s.partition());
        });
    }

    /** Adds the deltas to the stored rollups. Rows are written in key order to avoid deadlocks. */
    void addToRollups(Collection<RollupDelta> deltas) {
        List<RollupDelta> sorted = deltas.stream()
                .sorted((a, b) -> new RollupDelta.Key(a.seriesKey, a.bucketStart)
                        .compareTo(new RollupDelta.Key(b.seriesKey, b.bucketStart)))
                .toList();
        jdbc.batchUpdate("""
                INSERT INTO rollup_1m (series_key, metric, labels, bucket_start, count, sum, min, max)
                VALUES (?, ?, ?::jsonb, ?, ?, ?, ?, ?)
                ON CONFLICT (series_key, bucket_start) DO UPDATE SET
                    count = rollup_1m.count + EXCLUDED.count,
                    sum   = rollup_1m.sum + EXCLUDED.sum,
                    min   = LEAST(rollup_1m.min, EXCLUDED.min),
                    max   = GREATEST(rollup_1m.max, EXCLUDED.max)
                """, sorted, 500, (ps, d) -> {
            ps.setString(1, d.seriesKey);
            ps.setString(2, d.metric);
            ps.setString(3, toJson(d.labels));
            ps.setTimestamp(4, Timestamp.from(d.bucketStart));
            ps.setLong(5, d.count);
            ps.setDouble(6, d.sum);
            ps.setDouble(7, d.min);
            ps.setDouble(8, d.max);
        });
    }

    private String toJson(Map<String, String> labels) {
        try {
            return mapper.writeValueAsString(labels);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
