package io.metricsrollup.aggregator;

import io.metricsrollup.PipelineProperties;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.stereotype.Component;

/**
 * Reads {@code metrics.raw} in batches. The database, not Kafka, decides where to resume: when
 * partitions are assigned, the consumer seeks to the offsets stored with the rollups.
 *
 * <p>Each poll is processed on the consumer thread before the next poll, so the app never holds
 * more than {@code max.poll.records} records. If the database is slow, the backlog stays in Kafka.
 */
@Component
class AggregatorListener implements ConsumerSeekAware {

    private final RollupBatchProcessor processor;
    private final RollupRepository repository;
    private final String topic;

    AggregatorListener(RollupBatchProcessor processor, RollupRepository repository, PipelineProperties props) {
        this.processor = processor;
        this.repository = repository;
        this.topic = props.rawTopic();
    }

    @KafkaListener(id = "rollup-aggregator", topics = "${pipeline.raw-topic}",
            autoStartup = "${pipeline.aggregator.enabled:true}")
    void onBatch(List<ConsumerRecord<String, String>> records) {
        processor.process(records);
    }

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        Map<Integer, Long> stored = repository.nextOffsets(topic);
        for (TopicPartition tp : assignments.keySet()) {
            Long next = stored.get(tp.partition());
            if (next != null) {
                callback.seek(tp.topic(), tp.partition(), next);
            } else {
                callback.seekToBeginning(List.of(tp));
            }
        }
    }
}
