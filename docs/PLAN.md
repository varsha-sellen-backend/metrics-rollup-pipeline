# Implementation plan

Written before any code. One step per acceptance criterion, each step starts
with a failing test.

## 0. Skeleton
Maven project, Spring Boot app that starts, Flyway migration for
`rollup_1m` and `consumer_offsets`, Docker Compose with Kafka (KRaft) and
PostgreSQL, a Testcontainers base class shared by integration tests.

## 1. Validation and DLQ
- Unit tests for `SampleParser`: valid sample, each missing field, bad JSON,
  bad timestamp, future timestamp, NaN, bad metric name, too many labels.
- Integration test: mix of valid and invalid messages; invalid ones appear on
  `metrics.dlq` with an `x-dlq-reason` header; valid ones all reach the DB.
- Design: values are read as `String` and parsed by our code, so a bad
  payload can never become a poison pill in the deserializer. The DLQ send
  is synchronous and happens before the DB commit. Trade-off: a crash after
  the DLQ send and before the commit can publish the same bad message twice
  (DLQ is at-least-once). Rollups stay exact.

## 2. Partition key
- Unit test: `SeriesKey` sorts labels, so `{region,host}` and `{host,region}`
  give the same key.
- Simulator test: the producer record key is the series key.

## 3. Rollups
- Integration test: known samples in two buckets give exact count, sum, min,
  max per series and bucket.
- Design: aggregate a poll's records in memory per (series, bucket), then one
  `INSERT ... ON CONFLICT DO UPDATE` batch with `count + excluded.count`,
  `LEAST`, `GREATEST`.

## 4. Crash safety
- Integration test: a fault hook throws after rollups are written but before
  commit; then the app is stopped mid-stream and restarted with a **new
  consumer group id** (so Kafka has no committed offsets for it). Totals must
  equal the expected totals exactly, not double.
- Design: `consumer_offsets(topic, partition, next_offset, watermark)` is
  updated in the same transaction as the rollups. On partition assignment
  the listener seeks to `next_offset`. In the transaction the row is locked
  with `SELECT ... FOR UPDATE` and records below `next_offset` are skipped,
  which also protects against a zombie consumer after a rebalance.

## 5. Late samples
- Integration test: watermark at 12:10; a 12:06 sample updates its bucket, a
  12:04 sample is dropped and `samples_dropped_late_total` goes up by one.
- Design: watermark = newest accepted sample timestamp on the partition,
  stored in `consumer_offsets`, so the decision is the same after a restart.

## 6. Backpressure
- Integration test: a test-only Postgres trigger runs `pg_sleep` on every
  rollup insert; 3,000 samples go in; the largest batch the processor saw is
  at most `max.poll.records`; totals are exact at the end.
- Design: synchronous batch listener, `max.poll.records` bound,
  `max.poll.interval.ms` well above worst-case batch time, unlimited retry
  back-off on DB errors so nothing is skipped.

## 7. Horizontal scaling
- Integration test: instance A starts, half the samples are sent, instance B
  joins the same group (rebalance), the rest are sent. 10,000 samples over
  50 series; totals equal the expected sums exactly.

## 8. Query API
- MockMvc + DB tests: 1m buckets, 5m merged buckets, avg computed, limit,
  and 400 problem responses for bad ranges, unknown step, missing params.

## 9. Observability
- Integration test: after consuming, `/actuator/prometheus` lists
  `samples_ingested_total`, `samples_dlq_total`,
  `samples_dropped_late_total`, `rollup_write_seconds`, and the Kafka client
  `records_lag_max` metric.

## 10. Load test
- Simulator profile: rate, series count, duration. Run it against the
  Compose stack and write measured numbers in the README with the machine
  details.
