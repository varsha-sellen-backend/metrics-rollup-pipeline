package io.metricsrollup.simulator;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.metricsrollup.sample.ParseResult;
import io.metricsrollup.sample.SampleParser;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class SampleGeneratorTest {

    private static final Instant NOW = Instant.parse("2026-01-01T12:00:00Z");

    @Test
    void cyclesThroughTheConfiguredNumberOfSeries() {
        var generator = new SampleGenerator(250, 7);
        Set<String> keys = new HashSet<>();
        IntStream.range(0, 1000).forEach(i -> keys.add(generator.next(NOW).seriesKey()));
        assertThat(keys).hasSize(250);
    }

    @Test
    void everyGeneratedSamplePassesValidation() {
        var generator = new SampleGenerator(50, 7);
        var mapper = new ObjectMapper();
        var parser = new SampleParser(mapper, Clock.fixed(NOW, ZoneOffset.UTC), Duration.ofMinutes(1));
        for (int i = 0; i < 500; i++) {
            var record = SampleRecords.toRecord("t", generator.next(NOW), mapper);
            assertThat(parser.parse(record.value())).isInstanceOf(ParseResult.Valid.class);
        }
    }

    @Test
    void sameSeedGivesTheSameValues() {
        var a = new SampleGenerator(10, 42);
        var b = new SampleGenerator(10, 42);
        for (int i = 0; i < 20; i++) {
            assertThat(a.next(NOW).value()).isEqualTo(b.next(NOW).value());
        }
    }
}
