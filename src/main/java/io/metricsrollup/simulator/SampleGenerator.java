package io.metricsrollup.simulator;

import io.metricsrollup.sample.Sample;
import java.time.Instant;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Produces samples round-robin over a fixed set of series, like a fleet of agents each reporting
 * one metric. Values are random but repeatable for a given seed.
 */
public class SampleGenerator {

    private static final String[] METRICS = {"cpu_usage", "memory_used_bytes", "net_rx_bytes", "disk_io_ops"};
    private static final String[] REGIONS = {"eu-south-1", "eu-west-1", "us-east-1"};

    private final int seriesCount;
    private final SplittableRandom random;
    private long next;

    public SampleGenerator(int seriesCount, long seed) {
        this.seriesCount = seriesCount;
        this.random = new SplittableRandom(seed);
    }

    public Sample next(Instant now) {
        int series = (int) (next++ % seriesCount);
        String metric = METRICS[series % METRICS.length];
        int host = series / METRICS.length;
        var labels = new TreeMap<>(Map.of("host", "host-" + host, "region", REGIONS[host % REGIONS.length]));
        return new Sample(UUID.randomUUID().toString(), metric, labels, now, Math.round(random.nextDouble() * 10000) / 100.0);
    }
}
