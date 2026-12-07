# metrics-rollup-pipeline

## Purpose
A Kafka-based pipeline that ingests metric samples from simulated agents,
rolls them up into one-minute aggregates, stores them in PostgreSQL and serves
them through a query API. It is a small-scale version of a monitoring
product's backend, built to show correctness under crashes, slow storage and
horizontal scaling. It does not try to be fast at any cost.

## Flow
simulator -> Kafka topic `metrics.raw` -> aggregator -> PostgreSQL -> query API
                                       \-> Kafka topic `metrics.dlq` (invalid messages)

## Glossary
- **Sample**: one measurement of one series at one instant.
- **Series**: a metric name plus a set of labels, e.g. `cpu_usage{host=a,region=eu}`.
- **Series key**: `name` + labels sorted by key, e.g. `cpu_usage|host=a|region=eu`.
- **Bucket**: a one-minute window, aligned to UTC minute boundaries
  (`bucket_start = floor(timestamp to the minute)`).
- **Watermark**: the newest sample timestamp the aggregator has seen on a
  partition. "Late" is measured against it, not against the wall clock, so
  replays and tests behave the same way.

## Sample message (JSON)
| field       | type              | rule                                         |
|-------------|-------------------|----------------------------------------------|
| `sampleId`  | string (UUID)     | required, unique per sample                  |
| `metric`    | string            | required, `[a-z_][a-z0-9_]*`, max 128 chars  |
| `labels`    | map string→string | required keys `host`, `region`; max 10 labels|
| `timestamp` | ISO-8601 UTC      | required, not more than 1 min in the future  |
| `value`     | number            | required, finite (no NaN or Infinity)        |

## Acceptance criteria
1. **Validation and DLQ.** A message that cannot be parsed, misses a required
   field, has a bad timestamp or a non-finite value is published to
   `metrics.dlq` with the original payload and a reason header. Valid
   messages are never dropped by validation.
2. **Partition key.** The simulator uses the series key as the Kafka key, so
   all samples of one series land on one partition and stay in order.
3. **Rollups.** For each series and bucket the aggregator stores `count`,
   `sum`, `min`, `max`. Average is `sum / count`, computed on read, never
   stored, so rollups can always be merged.
4. **Crash safety (exactly-once effect).** Consumer offsets are written to a
   PostgreSQL table in the same transaction as the rollup updates, and on
   start the consumer seeks to the stored offsets. Kafka commits are not
   relied on. A test kills the aggregator mid-stream, restarts it and gets
   exactly the same totals as a run with no crash. Each offsets row also
   holds the partition watermark, so late-sample decisions survive a restart.
5. **Late samples.** A sample up to 5 minutes older than the partition
   watermark updates its bucket. An older one is not stored and increments
   the `samples_dropped_late` counter.
6. **Backpressure.** The consumer handles one poll at a time, at most
   `max.poll.records` records, and does not poll again until that batch's
   database transaction commits. A slow database therefore slows
   consumption and the backlog waits in Kafka (visible as lag), not in an
   in-memory queue. A test adds latency to every rollup write and checks
   that no batch exceeds the bound and no sample is lost.
7. **Horizontal scaling.** Two aggregator instances in one consumer group
   produce the same totals as one instance. Test: 10,000 samples with a
   known expected sum per series, including a rebalance mid-run. Test
   values are whole numbers so floating point sums are exact.
8. **Query API.** `GET /series?metric=&from=&to=&step=1m|5m&limit=`
   returns buckets per series with `count`, `sum`, `min`, `max`, `avg`.
   `5m` is merged from `1m` rows on read. `limit` defaults to 1,000 and is
   capped at 10,000. `from >= to`, a range over 24 hours, an unknown step
   or a bad timestamp returns `400` with an RFC 7807 `application/problem+json` body.
9. **Observability.** Micrometer metrics, exposed at `/actuator/prometheus`:
   `samples_ingested_total`, `samples_dlq_total`, `samples_dropped_late_total`,
   consumer lag (the Kafka client's `records-lag-max`, per consumer), and a
   timer for rollup write latency.
10. **Load test.** The simulator can send N samples per second over M series.
    The README reports the throughput and lag I measured on my own machine,
    with the hardware and settings, and makes no claims I did not test.

## Design constraints
Java 21, Spring Boot 3, Spring Kafka, PostgreSQL with Flyway migrations,
Testcontainers for Kafka and PostgreSQL, Docker Compose to run it locally.
Each criterion starts with a failing test.

## Out of scope
Authentication, UI, alerting, long-term retention, multi-tenancy, schema
registry.

## Open questions (decide before step 3)
- Upsert style: `INSERT ... ON CONFLICT DO UPDATE` per row, or stage in a
  temp table and merge? (Start with ON CONFLICT; measure.)
- Is the watermark per partition enough, or should it be per series?
- What batch size to start with for criterion 6? (Start with 500.)

## Notes for the README (scale ideas, not experience)
What changes at much larger volume: series cardinality limits per tenant,
partitioning the rollup table by time, wide-row stores (Cassandra-style)
keyed by series and time bucket, downsampling older data to 1h, and moving
the in-memory aggregation into a stream processor.
