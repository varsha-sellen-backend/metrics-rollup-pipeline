package io.metricsrollup;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest
class ApplicationStartsIT extends IntegrationTestSupport {

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registerContainers(registry, "starts");
    }

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void flywayCreatesTheTables() {
        // Other test classes share this database, so check the tables exist rather than that they are empty.
        assertThat(jdbc.queryForList(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'", String.class))
                .contains("rollup_1m", "consumer_offsets");
    }
}
