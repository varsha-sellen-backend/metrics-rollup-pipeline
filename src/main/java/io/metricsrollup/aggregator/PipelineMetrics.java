package io.metricsrollup.aggregator;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

/**
 * Application metrics. Counters are only increased after a batch commits, so a retried batch
 * is not counted twice. Kafka consumer lag comes from the Kafka client metrics that Spring Boot
 * binds automatically ({@code kafka_consumer_fetch_manager_records_lag}).
 */
@Component
public class PipelineMetrics {

    final Counter ingested;
    final Counter deadLettered;
    final Counter droppedLate;
    final Timer rollupWrite;
    final DistributionSummary batchSize;

    PipelineMetrics(MeterRegistry registry) {
        ingested = Counter.builder("samples_ingested").description("Valid samples added to rollups").register(registry);
        deadLettered = Counter.builder("samples_dlq").description("Invalid messages sent to the DLQ").register(registry);
        droppedLate = Counter.builder("samples_dropped_late")
                .description("Samples older than the late tolerance").register(registry);
        rollupWrite = Timer.builder("rollup_write").description("Time to write one batch transaction")
                .publishPercentileHistogram().register(registry);
        batchSize = DistributionSummary.builder("rollup_batch_records")
                .description("Records handled per batch transaction").register(registry);
    }
}
