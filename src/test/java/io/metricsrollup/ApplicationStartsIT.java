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
        assertThat(jdbc.queryForObject("SELECT count(*) FROM rollup_1m", Long.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM consumer_offsets", Long.class)).isZero();
    }
}
