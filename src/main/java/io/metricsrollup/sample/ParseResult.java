package io.metricsrollup.sample;

/** Result of parsing one Kafka message: either a valid sample or the reason it was rejected. */
public sealed interface ParseResult {

    record Valid(Sample sample) implements ParseResult {
    }

    record Invalid(String reason) implements ParseResult {
    }
}
