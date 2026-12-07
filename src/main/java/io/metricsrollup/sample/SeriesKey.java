package io.metricsrollup.sample;

import java.util.Map;
import java.util.TreeMap;

/**
 * Builds the identity of a series: metric name plus labels sorted by key,
 * e.g. {@code cpu_usage|host=a|region=eu}. It is also the Kafka message key,
 * so every sample of a series goes to the same partition and stays in order.
 */
public final class SeriesKey {

    private SeriesKey() {
    }

    public static String of(String metric, Map<String, String> labels) {
        StringBuilder key = new StringBuilder(metric);
        new TreeMap<>(labels).forEach((name, value) -> key.append('|').append(name).append('=').append(value));
        return key.toString();
    }
}
