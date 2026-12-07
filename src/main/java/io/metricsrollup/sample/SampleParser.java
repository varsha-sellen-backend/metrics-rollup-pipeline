package io.metricsrollup.sample;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Turns a raw Kafka value into a {@link Sample} or a rejection reason.
 * The consumer reads values as plain strings and calls this, so a bad
 * payload never breaks the Kafka deserializer.
 */
public class SampleParser {

    private static final List<String> REQUIRED_FIELDS = List.of("sampleId", "metric", "labels", "timestamp", "value");
    private static final List<String> REQUIRED_LABELS = List.of("host", "region");
    private static final Pattern METRIC_NAME = Pattern.compile("[a-z_][a-z0-9_]{0,127}");
    private static final int MAX_LABELS = 10;

    private final ObjectMapper mapper;
    private final Clock clock;
    private final Duration maxFutureSkew;

    public SampleParser(ObjectMapper mapper, Clock clock, Duration maxFutureSkew) {
        this.mapper = mapper;
        this.clock = clock;
        this.maxFutureSkew = maxFutureSkew;
    }

    public ParseResult parse(String json) {
        JsonNode node;
        try {
            node = json == null ? null : mapper.readTree(json);
        } catch (JsonProcessingException e) {
            node = null;
        }
        if (node == null || !node.isObject()) {
            return invalid("malformed JSON");
        }
        for (String field : REQUIRED_FIELDS) {
            if (!node.hasNonNull(field)) {
                return invalid("missing field: " + field);
            }
        }

        String metric = node.get("metric").asText();
        if (!METRIC_NAME.matcher(metric).matches()) {
            return invalid("bad metric name");
        }

        JsonNode labelsNode = node.get("labels");
        if (!labelsNode.isObject()) {
            return invalid("labels is not an object");
        }
        if (labelsNode.size() > MAX_LABELS) {
            return invalid("too many labels");
        }
        SortedMap<String, String> labels = new TreeMap<>();
        labelsNode.fields().forEachRemaining(e -> labels.put(e.getKey(), e.getValue().asText()));
        for (String label : REQUIRED_LABELS) {
            if (!labels.containsKey(label)) {
                return invalid("missing label: " + label);
            }
        }

        Instant timestamp;
        try {
            timestamp = Instant.parse(node.get("timestamp").asText());
        } catch (DateTimeParseException e) {
            return invalid("bad timestamp");
        }
        if (timestamp.isAfter(clock.instant().plus(maxFutureSkew))) {
            return invalid("timestamp in the future");
        }

        JsonNode valueNode = node.get("value");
        // Only real JSON numbers are accepted. "NaN" or "12" as strings are rejected,
        // and JSON itself cannot express NaN or Infinity, so the value is always finite.
        if (!valueNode.isNumber() || !Double.isFinite(valueNode.asDouble())) {
            return invalid("value is not a number");
        }

        return new ParseResult.Valid(new Sample(
                node.get("sampleId").asText(), metric, labels, timestamp, valueNode.asDouble()));
    }

    private static ParseResult invalid(String reason) {
        return new ParseResult.Invalid(reason);
    }
}
