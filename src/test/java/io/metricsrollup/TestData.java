package io.metricsrollup;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.metricsrollup.sample.Sample;
import io.metricsrollup.simulator.SampleRecords;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.jdbc.core.JdbcTemplate;

/** Helpers shared by integration tests: build samples, send them, read totals back. */
public final class TestData {

    public static final Instant BASE = Instant.parse("2026-01-01T12:00:00Z");
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private TestData() {
    }

    public record Totals(long count, double sum) {
        Totals plus(double value) {
            return new Totals(count + 1, sum + value);
        }
    }

    public static Sample sample(String metric, String host, Instant timestamp, double value) {
        return new Sample(UUID.randomUUID().toString(), metric,
                new TreeMap<>(Map.of("host", host, "region", "eu")), timestamp, value);
    }

    /**
     * {@code n} samples spread over {@code seriesCount} series. Values are whole numbers so the
     * expected sums are exact. Timestamps only move forward, one second per sample, so nothing is late.
     */
    public static List<Sample> samples(String metric, int seriesCount, int n, int startIndex) {
        List<Sample> samples = new ArrayList<>(n);
        for (int i = startIndex; i < startIndex + n; i++) {
            samples.add(sample(metric, "host-" + (i % seriesCount), BASE.plusSeconds(i), i % 100));
        }
        return samples;
    }

    public static Map<String, Totals> expectedTotals(List<Sample> samples) {
        Map<String, Totals> totals = new HashMap<>();
        for (Sample s : samples) {
            totals.merge(s.seriesKey(), new Totals(1, s.value()), (a, b) -> new Totals(a.count + b.count, a.sum + b.sum));
        }
        return totals;
    }

    public static Map<String, Totals> storedTotals(JdbcTemplate jdbc, String metric) {
        Map<String, Totals> totals = new HashMap<>();
        jdbc.query("SELECT series_key, sum(count) AS c, sum(sum) AS s FROM rollup_1m WHERE metric = ? GROUP BY series_key",
                rs -> {
                    totals.put(rs.getString("series_key"), new Totals(rs.getLong("c"), rs.getDouble("s")));
                }, metric);
        return totals;
    }

    /** Sum of next_offset over all partitions = number of records the aggregator has committed. */
    public static long committedRecords(JdbcTemplate jdbc, String topic) {
        Long n = jdbc.queryForObject("SELECT coalesce(sum(next_offset), 0) FROM consumer_offsets WHERE topic = ?",
                Long.class, topic);
        return n == null ? 0 : n;
    }

    public static KafkaProducer<String, String> producer(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(props);
    }

    public static void send(String bootstrapServers, String topic, List<Sample> samples) {
        try (var producer = producer(bootstrapServers)) {
            for (Sample s : samples) {
                producer.send(SampleRecords.toRecord(topic, s, MAPPER));
            }
            producer.flush();
        }
    }

    public static void sendRaw(String bootstrapServers, String topic, String key, String value) {
        try (var producer = producer(bootstrapServers)) {
            producer.send(new ProducerRecord<>(topic, key, value));
            producer.flush();
        }
    }
}
