package io.metricsrollup.simulator;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param rate     target samples per second
 * @param series   number of distinct series
 * @param duration how long to send
 */
@ConfigurationProperties(prefix = "simulator")
public record SimulatorProperties(int rate, int series, Duration duration, long seed) {
}
