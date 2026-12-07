package io.metricsrollup.aggregator;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.metricsrollup.PipelineProperties;
import io.metricsrollup.sample.SampleParser;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
class AggregatorConfig {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    SampleParser sampleParser(ObjectMapper mapper, Clock clock, PipelineProperties props) {
        return new SampleParser(mapper, clock, props.maxFutureSkew());
    }

    /**
     * A failed batch (for example the database is down) is retried forever, once a second.
     * The default handler gives up after a few tries and skips the records, which would lose samples.
     * Invalid messages never reach this point: they go to the DLQ inside the batch.
     */
    @Bean
    CommonErrorHandler errorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS));
    }
}
