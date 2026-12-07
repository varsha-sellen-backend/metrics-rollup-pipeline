package io.metricsrollup.simulator;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.metricsrollup.sample.Sample;
import org.apache.kafka.clients.producer.ProducerRecord;

public final class SampleRecords {

    private SampleRecords() {
    }

    public static ProducerRecord<String, String> toRecord(String topic, Sample sample, ObjectMapper mapper) {
        throw new UnsupportedOperationException("not implemented yet");
    }
}
