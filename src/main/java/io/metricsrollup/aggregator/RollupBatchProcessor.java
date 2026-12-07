package io.metricsrollup.aggregator;

import io.metricsrollup.PipelineProperties;
import io.metricsrollup.sample.ParseResult;
import io.metricsrollup.sample.Sample;
import io.metricsrollup.sample.SampleParser;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Applies one poll's records to the rollups in a single database transaction, together with the
 * new offsets and watermarks. Either all of it is committed or none of it is.
 */
@Component
public class RollupBatchProcessor {

    private static final BatchFaultInjector NO_FAULTS = () -> { };

    private final RollupRepository repository;
    private final SampleParser parser;
    private final DeadLetterPublisher deadLetters;
    private final PipelineMetrics metrics;
    private final TransactionTemplate tx;
    private final BatchFaultInjector faults;
    private final String topic;
    private final Duration lateTolerance;

    RollupBatchProcessor(RollupRepository repository, SampleParser parser, DeadLetterPublisher deadLetters,
                         PipelineMetrics metrics, TransactionTemplate tx, ObjectProvider<BatchFaultInjector> faults,
                         PipelineProperties props) {
        this.repository = repository;
        this.parser = parser;
        this.deadLetters = deadLetters;
        this.metrics = metrics;
        this.tx = tx;
        this.faults = faults.getIfAvailable(() -> NO_FAULTS);
        this.topic = props.rawTopic();
        this.lateTolerance = props.lateTolerance();
    }

    private record Outcome(int ingested, int deadLettered, int droppedLate) {
    }

    public void process(List<ConsumerRecord<String, String>> records) {
        if (records.isEmpty()) {
            return;
        }
        Outcome outcome = metrics.rollupWrite.record(() -> tx.execute(status -> applyInTransaction(records)));
        // Only after commit: a batch that rolls back and is retried is not counted twice.
        metrics.batchSize.record(records.size());
        metrics.ingested.increment(outcome.ingested());
        metrics.deadLettered.increment(outcome.deadLettered());
        metrics.droppedLate.increment(outcome.droppedLate());
    }

    private Outcome applyInTransaction(List<ConsumerRecord<String, String>> records) {
        Map<Integer, List<ConsumerRecord<String, String>>> byPartition = new LinkedHashMap<>();
        for (var record : records) {
            byPartition.computeIfAbsent(record.partition(), p -> new ArrayList<>()).add(record);
        }
        Map<Integer, PartitionState> states = repository.lockPartitions(topic, byPartition.keySet());

        Map<RollupDelta.Key, RollupDelta> deltas = new HashMap<>();
        int ingested = 0;
        int deadLettered = 0;
        int droppedLate = 0;

        for (var entry : byPartition.entrySet()) {
            PartitionState state = states.get(entry.getKey());
            long nextOffset = state.nextOffset();
            Instant watermark = state.watermark();

            for (var record : entry.getValue()) {
                if (record.offset() < nextOffset) {
                    continue; // already applied by an earlier transaction (replay or zombie consumer)
                }
                nextOffset = record.offset() + 1;

                switch (parser.parse(record.value())) {
                    case ParseResult.Invalid invalid -> {
                        deadLetters.publish(record, invalid.reason());
                        deadLettered++;
                    }
                    case ParseResult.Valid valid -> {
                        Sample sample = valid.sample();
                        if (watermark != null && sample.timestamp().isBefore(watermark.minus(lateTolerance))) {
                            droppedLate++;
                        } else {
                            deltas.computeIfAbsent(RollupDelta.Key.of(sample), k -> new RollupDelta(sample))
                                    .add(sample.value());
                            if (watermark == null || sample.timestamp().isAfter(watermark)) {
                                watermark = sample.timestamp();
                            }
                            ingested++;
                        }
                    }
                }
            }
            states.put(entry.getKey(), new PartitionState(entry.getKey(), nextOffset, watermark));
        }

        repository.addToRollups(deltas.values());
        repository.saveProgress(topic, states.values());
        faults.afterRollupsWritten();
        return new Outcome(ingested, deadLettered, droppedLate);
    }
}
