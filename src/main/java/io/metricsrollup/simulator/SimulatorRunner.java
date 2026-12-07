package io.metricsrollup.simulator;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.metricsrollup.PipelineProperties;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Sends {@code simulator.rate} samples per second for {@code simulator.duration}, then reports the
 * rate it really achieved. Pacing is done in 10 ms slots: each slot sends its share, then sleeps
 * until the next slot. If the producer cannot keep up, the achieved rate is lower and the log says so.
 */
@Component
@Profile("simulator")
class SimulatorRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(SimulatorRunner.class);
    private static final long SLOT_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final SimulatorProperties props;
    private final String topic;

    SimulatorRunner(KafkaTemplate<String, String> kafka, ObjectMapper mapper, Clock clock,
                    SimulatorProperties props, PipelineProperties pipeline) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.clock = clock;
        this.props = props;
        this.topic = pipeline.rawTopic();
    }

    @Override
    public void run(String... args) throws Exception {
        var generator = new SampleGenerator(props.series(), props.seed());
        long perSlot = Math.max(1, props.rate() / 100);
        long start = System.nanoTime();
        long end = start + props.duration().toNanos();
        long sent = 0;
        long slot = start;

        log.info("Simulator: {} samples/s over {} series for {}", props.rate(), props.series(), props.duration());
        while (System.nanoTime() < end) {
            for (int i = 0; i < perSlot; i++) {
                kafka.send(SampleRecords.toRecord(topic, generator.next(clock.instant()), mapper));
            }
            sent += perSlot;
            slot += SLOT_NANOS;
            long sleep = slot - System.nanoTime();
            if (sleep > 0) {
                TimeUnit.NANOSECONDS.sleep(sleep);
            }
        }
        kafka.flush();
        double seconds = Duration.ofNanos(System.nanoTime() - start).toMillis() / 1000.0;
        log.info("Simulator done: sent {} samples in {} s, achieved {} samples/s (target {})",
                sent, seconds, Math.round(sent / seconds), props.rate());
    }
}
