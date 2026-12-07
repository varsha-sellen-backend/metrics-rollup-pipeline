package io.metricsrollup.sample;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class SampleParserTest {

    private static final Instant NOW = Instant.parse("2026-01-01T12:00:00Z");
    private final SampleParser parser = new SampleParser(
            new ObjectMapper(), Clock.fixed(NOW, ZoneOffset.UTC), Duration.ofMinutes(1));

    private static final String VALID = """
            {"sampleId":"6f1c0e1e-6f43-4c39-9d43-6a2f5f7b9a10","metric":"cpu_usage",
             "labels":{"region":"eu","host":"a"},"timestamp":"2026-01-01T11:59:30Z","value":42.5}
            """;

    @Test
    void parsesAValidSample() {
        ParseResult result = parser.parse(VALID);

        assertThat(result).isInstanceOf(ParseResult.Valid.class);
        Sample sample = ((ParseResult.Valid) result).sample();
        assertThat(sample.metric()).isEqualTo("cpu_usage");
        assertThat(sample.labels()).containsExactly(
                java.util.Map.entry("host", "a"), java.util.Map.entry("region", "eu"));
        assertThat(sample.timestamp()).isEqualTo(Instant.parse("2026-01-01T11:59:30Z"));
        assertThat(sample.value()).isEqualTo(42.5);
        assertThat(sample.seriesKey()).isEqualTo("cpu_usage|host=a|region=eu");
    }

    @Test
    void rejectsSomethingThatIsNotJson() {
        assertInvalid("not json", "malformed JSON");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "sampleId  | missing field: sampleId",
        "metric    | missing field: metric",
        "labels    | missing field: labels",
        "timestamp | missing field: timestamp",
        "value     | missing field: value"
    })
    void rejectsAMissingField(String field, String reason) throws Exception {
        var mapper = new ObjectMapper();
        var node = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(VALID);
        node.remove(field);
        assertInvalid(mapper.writeValueAsString(node), reason);
    }

    @Test
    void rejectsABadTimestamp() {
        assertInvalid(VALID.replace("2026-01-01T11:59:30Z", "yesterday"), "bad timestamp");
    }

    @Test
    void rejectsATimestampTooFarInTheFuture() {
        assertInvalid(VALID.replace("2026-01-01T11:59:30Z", "2026-01-01T12:01:01Z"), "timestamp in the future");
    }

    @Test
    void acceptsATimestampWithinTheAllowedSkew() {
        assertThat(parser.parse(VALID.replace("2026-01-01T11:59:30Z", "2026-01-01T12:00:59Z")))
                .isInstanceOf(ParseResult.Valid.class);
    }

    @Test
    void rejectsANonNumericValue() {
        assertInvalid(VALID.replace("42.5", "\"high\""), "value is not a number");
    }

    @Test
    void rejectsNaN() {
        assertInvalid(VALID.replace("42.5", "\"NaN\""), "value is not a number");
    }

    @Test
    void rejectsABadMetricName() {
        assertInvalid(VALID.replace("cpu_usage", "CPU usage!"), "bad metric name");
    }

    @Test
    void rejectsMissingRequiredLabels() {
        assertInvalid(VALID.replace("\"host\":\"a\"", "\"zone\":\"a\""), "missing label: host");
    }

    @Test
    void rejectsTooManyLabels() {
        StringBuilder labels = new StringBuilder("\"host\":\"a\",\"region\":\"eu\"");
        for (int i = 0; i < 9; i++) {
            labels.append(",\"l").append(i).append("\":\"x\"");
        }
        assertInvalid(VALID.replace("\"region\":\"eu\",\"host\":\"a\"", labels), "too many labels");
    }

    private void assertInvalid(String json, String reason) {
        ParseResult result = parser.parse(json);
        assertThat(result).isInstanceOf(ParseResult.Invalid.class);
        assertThat(((ParseResult.Invalid) result).reason()).isEqualTo(reason);
    }
}
