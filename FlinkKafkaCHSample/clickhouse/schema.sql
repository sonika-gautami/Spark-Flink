-- Same DDL as SparkKafkaCHSample (kept local to this module)

CREATE TABLE IF NOT EXISTS events_aggregated
(
    window_start      DateTime,
    window_end        DateTime,
    user_id           String,
    event_type        LowCardinality(String),
    region            LowCardinality(String),
    total_events      Int64,
    total_revenue     Float64,
    total_items_sold  Int64,
    written_at        DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(written_at)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (window_start, user_id, event_type, region)
TTL window_start + INTERVAL 90 DAY DELETE;

