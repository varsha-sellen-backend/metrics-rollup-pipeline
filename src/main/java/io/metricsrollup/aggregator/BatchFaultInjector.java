package io.metricsrollup.aggregator;

/**
 * Test hook called inside the batch transaction, after the rollups are written and before commit.
 * Production has no bean of this type. Tests register one to simulate a crash at the worst moment.
 */
@FunctionalInterface
public interface BatchFaultInjector {

    void afterRollupsWritten();
}
