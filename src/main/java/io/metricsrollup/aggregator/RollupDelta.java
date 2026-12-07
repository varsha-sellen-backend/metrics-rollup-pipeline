package io.metricsrollup.aggregator;

import io.metricsrollup.sample.Sample;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.SortedMap;

/** Count, sum, min and max of the samples of one batch for one series and one minute. */
final class RollupDelta {

    final String seriesKey;
    final String metric;
    final SortedMap<String, String> labels;
    final Instant bucketStart;
    long count;
    double sum;
    double min = Double.POSITIVE_INFINITY;
    double max = Double.NEGATIVE_INFINITY;

    RollupDelta(Sample first) {
        this.seriesKey = first.seriesKey();
        this.metric = first.metric();
        this.labels = first.labels();
        this.bucketStart = bucketOf(first.timestamp());
    }

    static Instant bucketOf(Instant timestamp) {
        return timestamp.truncatedTo(ChronoUnit.MINUTES);
    }

    void add(double value) {
        count++;
        sum += value;
        min = Math.min(min, value);
        max = Math.max(max, value);
    }

    record Key(String seriesKey, Instant bucketStart) implements Comparable<Key> {
        static Key of(Sample sample) {
            return new Key(sample.seriesKey(), bucketOf(sample.timestamp()));
        }

        @Override
        public int compareTo(Key other) {
            int c = seriesKey.compareTo(other.seriesKey);
            return c != 0 ? c : bucketStart.compareTo(other.bucketStart);
        }
    }
}
