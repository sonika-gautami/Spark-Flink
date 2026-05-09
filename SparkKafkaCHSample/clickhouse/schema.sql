-- ─────────────────────────────────────────────────────────────
-- ClickHouse DDL
-- Run once to create the target table before starting the pipeline.
-- ─────────────────────────────────────────────────────────────

-- ReplacingMergeTree(written_at):
--   Keeps the row with the highest written_at value among rows
--   with the same ORDER BY key. This is the deduplication mechanism
--   that makes Spark restarts safe — re-sent rows are collapsed on merge.
--
-- PARTITION BY toYYYYMMDD:
--   One partition per day. TTL drops entire partitions atomically,
--   and queries with date predicates touch only relevant partitions.
--
-- ORDER BY (window_start, user_id, event_type, region):
--   Primary sort key — also the deduplication key for ReplacingMergeTree.
--   ClickHouse stores data sorted by this key for fast range scans.
--   Choose columns in order of cardinality (low → high) for best compression.
--
-- LowCardinality(String):
--   For columns with < ~10k distinct values (event_type, region, user_tier).
--   ClickHouse stores these as dictionary-encoded — ~3-5× compression gain,
--   faster filtering via dictionary lookup rather than string comparison.

CREATE TABLE IF NOT EXISTS events_aggregated
(
    window_start      DateTime         COMMENT 'Start of the 5-minute aggregation window (event time)',
    window_end        DateTime         COMMENT 'End of the 5-minute aggregation window',
    user_id           String           COMMENT 'UUID of the user who generated events',
    event_type        LowCardinality(String) COMMENT 'Type of event (click, purchase, ...)',
    region            LowCardinality(String) COMMENT 'User region from enrichment metadata',
    total_events      Int64            COMMENT 'Distinct event count in this window',
    total_revenue     Float64          COMMENT 'Sum of (quantity × price) for all items',
    total_items_sold  Int64            COMMENT 'Sum of item quantities',
    written_at        DateTime DEFAULT now() COMMENT 'Spark write timestamp — used for dedup'
)
ENGINE = ReplacingMergeTree(written_at)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (window_start, user_id, event_type, region)
TTL window_start + INTERVAL 90 DAY DELETE
SETTINGS
    index_granularity = 8192,
    -- Merge parts in background aggressively during off-peak hours
    -- This triggers deduplication and frees disk space from re-sent rows.
    merge_with_ttl_timeout = 3600;

-- ── Bloom filter skip index ──────────────────────────────────
-- Speeds up: SELECT ... WHERE user_id = '...' (point lookups by user)
-- False positive rate 0.01 = 1% → 99% of irrelevant granules skipped.
ALTER TABLE events_aggregated
    ADD INDEX IF NOT EXISTS user_id_bloom
        user_id
    TYPE bloom_filter(0.01)
    GRANULARITY 1;

-- ── Materialised view for event_type roll-up ────────────────
-- Pre-aggregates by event_type + region for dashboard queries.
-- Maintained automatically by ClickHouse as rows are inserted.
CREATE MATERIALIZED VIEW IF NOT EXISTS events_by_type_region
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (window_start, event_type, region)
AS SELECT
    window_start,
    event_type,
    region,
    sum(total_events)     AS total_events,
    sum(total_revenue)    AS total_revenue,
    sum(total_items_sold) AS total_items_sold
FROM events_aggregated
GROUP BY window_start, event_type, region;


-- ─────────────────────────────────────────────────────────────
-- Useful operational queries
-- ─────────────────────────────────────────────────────────────

-- Check for duplicate rows (should be 0 after ReplacingMergeTree merge)
-- Use FINAL to force dedup at query time (slower but accurate):
SELECT
    window_start, user_id, event_type, region,
    count(*) AS row_count
FROM events_aggregated FINAL
GROUP BY window_start, user_id, event_type, region
HAVING row_count > 1
LIMIT 10;

-- Force merge to trigger deduplication (run during off-peak):
OPTIMIZE TABLE events_aggregated FINAL;

-- Check partition sizes:
SELECT
    partition,
    formatReadableSize(sum(bytes_on_disk)) AS size_on_disk,
    sum(rows)                              AS total_rows,
    count()                                AS part_count
FROM system.parts
WHERE table = 'events_aggregated' AND active
GROUP BY partition
ORDER BY partition DESC
LIMIT 30;

-- Revenue by region for last 24h (hits materialized view):
SELECT
    region,
    sum(total_revenue)    AS revenue,
    sum(total_events)     AS events,
    sum(total_items_sold) AS items_sold
FROM events_by_type_region
WHERE window_start >= now() - INTERVAL 1 DAY
GROUP BY region
ORDER BY revenue DESC;
