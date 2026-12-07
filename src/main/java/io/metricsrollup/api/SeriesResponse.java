package io.metricsrollup.api;

import java.time.Instant;
import java.util.List;
import java.util.Map;

record SeriesResponse(String metric, String step, Instant from, Instant to, boolean truncated, List<Series> series) {

    record Series(String seriesKey, Map<String, String> labels, List<Point> points) {
    }

    /** {@code avg} is computed here from sum and count; it is never stored. */
    record Point(Instant bucket, long count, double sum, double min, double max, double avg) {
        static Point of(Instant bucket, long count, double sum, double min, double max) {
            return new Point(bucket, count, sum, min, max, sum / count);
        }
    }
}
