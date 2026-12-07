package io.metricsrollup.simulator;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.metricsrollup.sample.Sample;
import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

class SampleRecordsTest {

    @Test
    void theKafkaKeyIsTheSeriesKeySoOneSeriesStaysOnOnePartition() throws Exception {
        Sample sample = new Sample("id-1", "cpu_usage", new TreeMap<>(Map.of("region", "eu", "host", "a")),
                Instant.parse("2026-01-01T12:00:00Z"), 1.0);

        var record = SampleRecords.toRecord("metrics.raw", sample, new ObjectMapper());

        assertThat(record.topic()).isEqualTo("metrics.raw");
        assertThat(record.key()).isEqualTo("cpu_usage|host=a|region=eu");
        var json = new ObjectMapper().readTree(record.value());
        assertThat(json.get("timestamp").asText()).isEqualTo("2026-01-01T12:00:00Z");
        assertThat(json.get("labels").get("host").asText()).isEqualTo("a");
    }
}
