# metrics-rollup-pipeline

A small version of what the backend of a monitoring product does. Simulated
agents send metric samples to Kafka, an aggregator rolls them up into
one-minute aggregates in PostgreSQL, and an HTTP API serves them.

```
simulator ──► Kafka metrics.raw ──► aggregator ──► PostgreSQL rollup_1m ──► GET /series
                                        │
                                        └──► Kafka metrics.dlq (invalid messages, with reason)
```

The point of the project is correctness under failure, not raw speed: a
crash, a slow database or a second instance must not lose or double-count a
sample. The full requirements are in
[`specs/metrics-rollup-pipeline.md`](specs/metrics-rollup-pipeline.md), and
the plan written before any code is in [`docs/PLAN.md`](docs/PLAN.md).

## Stack
Java 21, Spring Boot 3.5, Spring Kafka, PostgreSQL 16 with Flyway,
Micrometer + Prometheus, Testcontainers, Docker Compose.

## Run it

```bash
docker compose up -d                       # Kafka (KRaft) + PostgreSQL
./mvnw package -DskipTests
java -jar target/metrics-rollup-pipeline-0.1.0-SNAPSHOT.jar          # aggregator + API on :8080
java -jar target/metrics-rollup-pipeline-0.1.0-SNAPSHOT.jar \
  --spring.profiles.active=simulator --simulator.rate=1000           # send samples for 60 s

curl "localhost:8080/series?metric=cpu_usage&from=2026-12-07T15:00:00Z&to=2026-12-07T16:00:00Z&step=5m&limit=20"
curl localhost:8080/actuator/prometheus | grep samples_
```

Tests (Docker needed for Testcontainers): `./mvnw verify`.

## How the important parts work

**Exactly-once effect on the rollups (criterion 4).** The table
`consumer_offsets(topic, partition, next_offset, watermark)` is updated in the
same PostgreSQL transaction as `rollup_1m`. When partitions are assigned, the
consumer seeks to the offsets stored in the database, not to Kafka's committed
offsets. Inside the transaction the offset rows are locked with
`SELECT ... FOR UPDATE` and any record below `next_offset` is skipped, so a
replay, a retry or a consumer that lost its partition in a rebalance cannot
apply the same record twice. `CrashRecoveryIT` fails one batch after the
rollups are written, stops the app, and restarts it with a new consumer group
(so Kafka would replay everything). Totals stay exact. With the seek and the
skip both disabled, the test fails with doubled counts.

**Invalid messages (criterion 1).** Values are read as plain strings and
validated by `SampleParser`, so a bad payload can never become a poison pill
in the deserializer. Rejected messages go to `metrics.dlq` with an
`x-dlq-reason` header. The DLQ send is synchronous and happens before the
database commit, so the DLQ is at-least-once: after a crash at the wrong
moment a bad message can appear there twice. The rollups are not affected.

**Ordering (criterion 2).** The Kafka key is the series key (metric name plus
sorted labels), so one series always lands on one partition, in order.

**Rollups (criterion 3).** `count`, `sum`, `min`, `max` per series per UTC
minute, written with `INSERT ... ON CONFLICT DO UPDATE`. The average is
computed on read, because averages cannot be merged and sums and counts can.

**Late samples (criterion 5).** Each partition has a watermark: the newest
accepted sample time. A sample more than 5 minutes behind it is dropped and
counted in `samples_dropped_late_total`. The watermark is stored with the
offsets, so the decision is the same after a restart or a replay.

**Backpressure (criterion 6).** The listener processes one poll (at most
`max.poll.records`, 500 by default) in one transaction on the consumer
thread, and only polls again after it commits. A slow database slows down
consumption and the backlog waits in Kafka as lag, not in memory.
`BackpressureIT` adds a 10 ms sleep to every insert and checks that no batch
exceeds the bound, that lag builds up in Kafka, and that nothing is lost.
Database errors are retried forever (once a second) instead of the Spring
Kafka default of giving up and skipping the batch.

**Horizontal scaling (criterion 7).** `ScalingIT` runs two app instances in
one consumer group, starts the second one mid-run to force a rebalance, sends
10,000 samples over 50 series and checks the totals are exact.

**Query API (criterion 8).** `GET /series?metric=&from=&to=&step=1m|5m&limit=`.
5-minute buckets are merged from 1-minute rows in SQL with `date_bin`.
Ranges over 24 hours, `from >= to`, unknown steps, bad timestamps and limits
outside 1..10,000 return `400` as RFC 7807 `application/problem+json`.

**Metrics (criterion 9).** At `/actuator/prometheus`:
`samples_ingested_total`, `samples_dlq_total`, `samples_dropped_late_total`,
`rollup_write_seconds` (batch transaction time), `rollup_batch_records`, and
the Kafka client's `kafka_consumer_fetch_manager_records_lag_max`.

## Load test (criterion 10)

Measured with `scripts/load-test.sh <rate> <series> <seconds>`: one aggregator
instance, 6 partitions, 1,000 series, 60 seconds of sending per run.

**Where this ran:** a 4 vCPU (Intel Xeon 2.3 GHz), 15 GB Linux cloud VM, with
Kafka, PostgreSQL, the aggregator (`-Xmx512m`) and the simulator all on that
one machine. It is not a production-like setup, and the numbers will be
different on another machine.

| Target rate | Sent | Max lag seen | Drained after sending stopped | Avg records per batch | Avg batch transaction |
|-------------|------|--------------|-------------------------------|-----------------------|-----------------------|
| 5,000/s     | 300,000   | 150      | yes, within the 5 s sampling interval | 50  | 4.3 ms |
| 20,000/s    | 1,200,000 | 1,364    | yes, within the 5 s sampling interval | 223 | 9.6 ms |
| 50,000/s    | 3,000,000 | 167,379  | yes, about 10 s after sending stopped | 498 | 9.3 ms |

What this shows:
- Up to 20,000 samples/s the aggregator kept up: lag stayed around one
  second of traffic or less.
- At 50,000 samples/s it fell behind (lag peaked at about 3 seconds of
  traffic). Batches were at the 500-record cap, and between two
  readings 7 seconds apart it ingested about 49,000 samples/s, so that is
  roughly the ceiling for one instance on this machine.
- After all runs, `sum(count)` in `rollup_1m` and `sum(next_offset)` in
  `consumer_offsets` were both exactly 4,650,000, the total sent.

Not measured: more than one aggregator instance under load, a separate
database host, memory use over time, query latency under load.

## What would change at much larger volume

These are ideas, not things I have run in production.

- **Cardinality limits.** The number of series, not the number of samples,
  is what breaks time series systems. Cap series per metric or per tenant
  and reject or count the excess.
- **Partition the rollup table by time** (daily PostgreSQL partitions) so
  old data is dropped by detaching a partition instead of deleting rows.
- **Wide-row stores** such as Cassandra, keyed by `(series, day)` with the
  minute as the clustering column, spread writes over many nodes and make a
  range read one partition read.
- **Downsampling**: keep 1m for days, 1h for months. The same
  count/sum/min/max merge used for the 5m step works for that.
- **Pre-aggregate in the stream** (Kafka Streams or Flink) when the database
  becomes the bottleneck, still committing offsets with the results.

## How AI was used
See [`AI_WORKFLOW.md`](AI_WORKFLOW.md) for the process and a log of the
mistakes the AI made and how they were caught.
