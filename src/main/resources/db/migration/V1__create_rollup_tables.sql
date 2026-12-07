-- One row per series per UTC minute. Average is not stored: avg = sum / count.
CREATE TABLE rollup_1m (
    series_key   TEXT             NOT NULL,
    metric       TEXT             NOT NULL,
    labels       JSONB            NOT NULL,
    bucket_start TIMESTAMPTZ      NOT NULL,
    count        BIGINT           NOT NULL,
    sum          DOUBLE PRECISION NOT NULL,
    min          DOUBLE PRECISION NOT NULL,
    max          DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (series_key, bucket_start)
);

CREATE INDEX rollup_1m_metric_bucket ON rollup_1m (metric, bucket_start);

-- Source of truth for consumer progress. Updated in the same transaction as
-- rollup_1m, so rollups and offsets can never disagree after a crash.
CREATE TABLE consumer_offsets (
    topic       TEXT        NOT NULL,
    partition   INT         NOT NULL,
    next_offset BIGINT      NOT NULL,
    watermark   TIMESTAMPTZ,
    PRIMARY KEY (topic, partition)
);
