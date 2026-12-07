package io.metricsrollup.simulator;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.metricsrollup.sample.Sample;
import java.io.UncheckedIOException;
import org.apache.kafka.clients.producer.ProducerRecord;

/** Turns a sample into the Kafka record the aggregator expects. */
public final class SampleRecords {

    private SampleRecords() {
    }

    public static ProducerRecord<String, String> toRecord(String topic, Sample sample, ObjectMapper mapper) {
        ObjectNode json = mapper.createObjectNode();
        json.put("sampleId", sample.sampleId());
        json.put("metric", sample.metric());
        ObjectNode labels = json.putObject("labels");
        sample.labels().forEach(labels::put);
        json.put("timestamp", sample.timestamp().toString());
        json.put("value", sample.value());
        try {
            return new ProducerRecord<>(topic, sample.seriesKey(), mapper.writeValueAsString(json));
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
