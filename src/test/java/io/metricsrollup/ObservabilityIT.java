package io.metricsrollup;

import static io.metricsrollup.TestData.BASE;
import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

/** Criterion 9: pipeline metrics and consumer lag at /actuator/prometheus. */
@SpringBootTest
@AutoConfigureMockMvc
@AutoConfigureObservability // Spring Boot turns metric exporters off in tests unless asked
@DirtiesContext
class ObservabilityIT extends IntegrationTestSupport {

    private static final String NAME = "observability-it";

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registerContainers(registry, NAME);
    }

    @Autowired
    MockMvc mvc;

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void prometheusEndpointExposesPipelineMetricsAndLag() throws Exception {
        TestData.send(KAFKA.getBootstrapServers(), NAME + ".raw", List.of(
                TestData.sample("obs_test", "a", BASE.plusSeconds(600), 1),
                TestData.sample("obs_test", "a", BASE, 2)));               // late, dropped
        TestData.sendRaw(KAFKA.getBootstrapServers(), NAME + ".raw", "k", "not json");
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30))
                .until(() -> TestData.committedRecords(jdbc, NAME + ".raw") == 3);

        mvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("samples_ingested_total 1.0")))
                .andExpect(content().string(containsString("samples_dlq_total 1.0")))
                .andExpect(content().string(containsString("samples_dropped_late_total 1.0")))
                .andExpect(content().string(containsString("rollup_write_seconds_count")))
                .andExpect(content().string(containsString("kafka_consumer_fetch_manager_records_lag_max{")));
    }
}
