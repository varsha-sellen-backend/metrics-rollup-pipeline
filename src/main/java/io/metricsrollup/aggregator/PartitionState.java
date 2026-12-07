package io.metricsrollup.aggregator;

import java.time.Instant;

/**
 * Progress of one partition as stored in {@code consumer_offsets}.
 *
 * @param nextOffset first offset not yet applied to the rollups
 * @param watermark  newest accepted sample timestamp on this partition, or null if none yet
 */
record PartitionState(int partition, long nextOffset, Instant watermark) {
}
