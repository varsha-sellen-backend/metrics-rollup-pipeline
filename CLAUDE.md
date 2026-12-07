# CLAUDE.md

Guidance for AI assistants working in this repository.

## What this is
A small metrics pipeline: simulator -> Kafka `metrics.raw` -> aggregator ->
PostgreSQL one-minute rollups -> query API. The spec in
`specs/metrics-rollup-pipeline.md` is the source of truth. If code and spec
disagree, stop and ask; do not quietly change either.

## Stack
Java 21, Spring Boot 3.5, Spring Kafka, PostgreSQL 16 with Flyway,
Micrometer + Prometheus, Testcontainers, Maven.

## Commands
- Build and run all tests: `./mvnw verify` (needs Docker for Testcontainers)
- One test class: `./mvnw test -Dtest=SampleParserTest`
- Local stack: `docker compose up -d`, then `./mvnw spring-boot:run`
- Simulator: `./mvnw spring-boot:run -Dspring-boot.run.profiles=simulator`

## Rules
- Work on one acceptance criterion at a time, in order.
- Write the failing test first and commit it separately from the code that
  makes it pass.
- Do not add dependencies without saying why.
- Never commit Kafka offsets outside the rollup database transaction and
  never treat Kafka-committed offsets as the source of truth.
- Never store averages; compute them on read.
- Sums use `double precision`; tests use whole-number values so sums are exact.
- Schema changes only through new Flyway migrations, never by editing an
  applied one.
- README numbers must come from a run that was actually done, with the
  machine and settings written next to them.

## Layout
- `sample/`      message model, parsing and validation, series key
- `aggregator/`  Kafka listener, batch processor, repository, DLQ publisher
- `api/`         query endpoint and RFC 7807 errors
- `simulator/`   load generator
- `src/main/resources/db/migration/` Flyway migrations
