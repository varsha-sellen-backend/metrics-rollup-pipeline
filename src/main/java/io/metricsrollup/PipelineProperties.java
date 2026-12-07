package io.metricsrollup;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Settings shared by the aggregator, the API and the simulator.
 *
 * @param rawTopic        topic the simulator writes and the aggregator reads
 * @param dlqTopic        topic for messages that fail validation
 * @param partitions      partition count used when the topics are created
 * @param lateTolerance   how far behind the partition watermark a sample may be
 * @param maxFutureSkew   how far ahead of the wall clock a timestamp may be
 */
@ConfigurationProperties(prefix = "pipeline")
public record PipelineProperties(
        String rawTopic,
        String dlqTopic,
        int partitions,
        Duration lateTolerance,
        Duration maxFutureSkew) {
}
