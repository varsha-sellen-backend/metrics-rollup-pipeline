package io.metricsrollup;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class MetricsRollupApplication {

    public static void main(String[] args) {
        SpringApplication.run(MetricsRollupApplication.class, args);
    }
}
