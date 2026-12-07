package io.metricsrollup.aggregator;

import static io.metricsrollup.TestData.BASE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.metricsrollup.IntegrationTestSupport;
import io.metricsrollup.TestData;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Criterion 1: invalid messages go to the DLQ with a reason, valid ones are all stored. */
@SpringBootTest
@DirtiesContext
class DeadLetterIT extends IntegrationTestSupport {

    private static final String NAME = "dlq-it";

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registerContainers(registry, NAME);
    }

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void invalidMessagesGoToTheDlqAndValidOnesAreStored() {
        String raw = NAME + ".raw";
        var valid = List.of(
                TestData.sample("dlq_ok", "a", BASE, 1),
                TestData.sample("dlq_ok", "a", BASE.plusSeconds(1), 2),
                TestData.sample("dlq_ok", "b", BASE.plusSeconds(2), 3));
        TestData.send(KAFKA.getBootstrapServers(), raw, valid.subList(0, 2));
        TestData.sendRaw(KAFKA.getBootstrapServers(), raw, "x", "not json");
        TestData.sendRaw(KAFKA.getBootstrapServers(), raw, "y",
                "{\"sampleId\":\"1\",\"metric\":\"dlq_ok\",\"labels\":{\"host\":\"a\",\"region\":\"eu\"},"
                        + "\"timestamp\":\"2026-01-01T12:00:00Z\"}");
        TestData.send(KAFKA.getBootstrapServers(), raw, valid.subList(2, 3));

        List<ConsumerRecord<String, String>> dead = readDlq(NAME + ".dlq", 2);
        assertThat(dead).extracting(ConsumerRecord::value)
                .containsExactlyInAnyOrder("not json",
                        "{\"sampleId\":\"1\",\"metric\":\"dlq_ok\",\"labels\":{\"host\":\"a\",\"region\":\"eu\"},"
                                + "\"timestamp\":\"2026-01-01T12:00:00Z\"}");
        assertThat(dead).extracting(r -> new String(r.headers().lastHeader("x-dlq-reason").value(), StandardCharsets.UTF_8))
                .containsExactlyInAnyOrder("malformed JSON", "missing field: value");

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(TestData.storedTotals(jdbc, "dlq_ok")).isEqualTo(TestData.expectedTotals(valid)));
    }

    private static List<ConsumerRecord<String, String>> readDlq(String topic, int expected) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dlq-reader");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 30_000;
            while (records.size() < expected && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach(records::add);
            }
        }
        return records;
    }
}
