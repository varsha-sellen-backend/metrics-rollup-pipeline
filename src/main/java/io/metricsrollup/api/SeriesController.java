package io.metricsrollup.api;

import java.time.Duration;
import java.time.Instant;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code GET /series?metric=&from=&to=&step=1m|5m&limit=}. Missing parameters and unparseable
 * timestamps are turned into problem responses by Spring ({@code spring.mvc.problemdetails.enabled}).
 */
@RestController
class SeriesController {

    static final Duration MAX_RANGE = Duration.ofHours(24);
    static final int DEFAULT_LIMIT = 1_000;
    static final int MAX_LIMIT = 10_000;

    private final SeriesQueryService queries;

    SeriesController(SeriesQueryService queries) {
        this.queries = queries;
    }

    @GetMapping("/series")
    SeriesResponse series(@RequestParam String metric,
                          @RequestParam Instant from,
                          @RequestParam Instant to,
                          @RequestParam(defaultValue = "1m") String step,
                          @RequestParam(defaultValue = "" + DEFAULT_LIMIT) int limit) {
        if (!from.isBefore(to)) {
            throw new InvalidQueryException("from must be before to");
        }
        if (Duration.between(from, to).compareTo(MAX_RANGE) > 0) {
            throw new InvalidQueryException("range must be at most 24 hours");
        }
        if (!SeriesQueryService.STEPS.containsKey(step)) {
            throw new InvalidQueryException("step must be 1m or 5m");
        }
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new InvalidQueryException("limit must be between 1 and " + MAX_LIMIT);
        }
        return queries.query(metric, from, to, step, limit);
    }
}
