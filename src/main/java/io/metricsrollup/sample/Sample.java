package io.metricsrollup.sample;

import java.time.Instant;
import java.util.SortedMap;

/** One measurement of one series at one instant. Labels are kept sorted by key. */
public record Sample(String sampleId, String metric, SortedMap<String, String> labels, Instant timestamp, double value) {

    public String seriesKey() {
        return SeriesKey.of(metric, labels);
    }
}
