package io.metricsrollup.aggregator;

import io.metricsrollup.PipelineProperties;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Sends a rejected message to the DLQ with the reason and its origin in headers.
 * The send is synchronous: the batch is not committed until the broker has the DLQ record.
 */
@Component
class DeadLetterPublisher {

    private final KafkaTemplate<String, String> kafka;
    private final String dlqTopic;

    DeadLetterPublisher(KafkaTemplate<String, String> kafka, PipelineProperties props) {
        this.kafka = kafka;
        this.dlqTopic = props.dlqTopic();
    }

    void publish(ConsumerRecord<String, String> original, String reason) {
        var record = new ProducerRecord<>(dlqTopic, original.key(), original.value());
        record.headers().add("x-dlq-reason", reason.getBytes(StandardCharsets.UTF_8));
        record.headers().add("x-original-topic", original.topic().getBytes(StandardCharsets.UTF_8));
        record.headers().add("x-original-partition", String.valueOf(original.partition()).getBytes(StandardCharsets.UTF_8));
        record.headers().add("x-original-offset", String.valueOf(original.offset()).getBytes(StandardCharsets.UTF_8));
        try {
            kafka.send(record).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while sending to DLQ", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("could not send to DLQ", e);
        }
    }
}
