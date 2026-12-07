package io.metricsrollup.sample;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Duration;

public class SampleParser {

    public SampleParser(ObjectMapper mapper, Clock clock, Duration maxFutureSkew) {
    }

    public ParseResult parse(String json) {
        throw new UnsupportedOperationException("not implemented yet");
    }
}
