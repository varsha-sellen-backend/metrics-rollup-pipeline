package io.metricsrollup.sample;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SeriesKeyTest {

    @Test
    void labelOrderDoesNotChangeTheKey() {
        Map<String, String> a = new LinkedHashMap<>();
        a.put("region", "eu");
        a.put("host", "a");
        Map<String, String> b = new LinkedHashMap<>();
        b.put("host", "a");
        b.put("region", "eu");

        assertThat(SeriesKey.of("cpu_usage", a))
                .isEqualTo(SeriesKey.of("cpu_usage", b))
                .isEqualTo("cpu_usage|host=a|region=eu");
    }

    @Test
    void differentLabelValuesGiveDifferentKeys() {
        assertThat(SeriesKey.of("cpu_usage", Map.of("host", "a", "region", "eu")))
                .isNotEqualTo(SeriesKey.of("cpu_usage", Map.of("host", "b", "region", "eu")));
    }
}
