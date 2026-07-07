-- ============================================================================
-- Optimization ops — run on a schedule (e.g. after each bin / nightly).
-- Statistics for the CBO, materialized views for recurring rollups, and
-- compaction to fight the small-file problem.
-- ============================================================================
USE ntt_traffic;

-- ----------------------------------------------------------------------------
-- 1. STATISTICS (the #1 thing people skip; CBO/Trino are blind without these)
--    Spark's batch job already ANALYZEs gold + bitmap after each write.
--    Run these for the bronze/dim tables and after Hive-native inserts.
-- ----------------------------------------------------------------------------
ANALYZE TABLE bronze_flow   PARTITION (dt, hour) COMPUTE STATISTICS;
ANALYZE TABLE bronze_flow   COMPUTE STATISTICS FOR COLUMNS src_ip, app, protocol;
ANALYZE TABLE bronze_radius PARTITION (dt, hour) COMPUTE STATISTICS;
ANALYZE TABLE bronze_radius COMPUTE STATISTICS FOR COLUMNS framed_ip, acct_session_id;
ANALYZE TABLE dim_tower      COMPUTE STATISTICS FOR COLUMNS cell_id;
ANALYZE TABLE dim_subscriber COMPUTE STATISTICS FOR COLUMNS msisdn, msisdn_id;
-- (In Trino, the equivalent is: ANALYZE ntt_traffic.gold_traffic_10min;)

-- ----------------------------------------------------------------------------
-- 2. MATERIALIZED VIEWS — replace legacy indexes for recurring aggregations.
--    Hive auto-rewrites matching queries to use these. (Removed CREATE INDEX in
--    Hive 3.0 / HIVE-18448 — MVs + ORC bloom filters are the modern replacement.)
-- ----------------------------------------------------------------------------

-- Hourly metric rollup by app x geo (sums are trivially reaggregatable)
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_hourly_app_geo
STORED AS ORC AS
SELECT dt, hour, app, country, province,
       SUM(total_bytes)        AS total_bytes,
       SUM(total_up_bytes)     AS up_bytes,
       SUM(total_down_bytes)   AS down_bytes,
       SUM(flow_count)         AS flow_count
FROM gold_traffic_10min
GROUP BY dt, hour, app, country, province;

-- Daily metric rollup
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_app
STORED AS ORC AS
SELECT dt, app, SUM(total_bytes) AS total_bytes, SUM(flow_count) AS flow_count
FROM gold_traffic_10min
GROUP BY dt, app;

-- ⚠️ NOTE: unique-user rollups use the RoaringBitmap UDAF (rb_merge), which is a
-- custom function. Putting a UDAF inside a materialized view is fragile (the
-- function must be a permanent, available UDAF and Hive must accept it in the MV
-- definition). Prefer a plain query/view for the bitmap rollup rather than an MV:
CREATE VIEW IF NOT EXISTS v_hourly_uniq_users AS
SELECT dt, hour, rb_cardinality(rb_merge(msisdn_bitmap)) AS uniq_users
FROM gold_traffic_10min_msisdn_bm
GROUP BY dt, hour;

-- Recover the unique-MSISDN LIST for a group (decode bitmap -> ids -> join dict):
-- SELECT s.msisdn
-- FROM gold_traffic_10min_msisdn_bm bm
-- LATERAL VIEW explode(rb_to_array(bm.msisdn_bitmap)) t AS msisdn_id
-- JOIN dim_subscriber s ON s.msisdn_id = t.msisdn_id
-- WHERE bm.group_id = <g>;

-- ----------------------------------------------------------------------------
-- 3. COMPACTION — streaming ingest creates many small ORC files in bronze.
--    Non-transactional ORC: CONCATENATE merges files within a partition.
-- ----------------------------------------------------------------------------
ALTER TABLE bronze_flow   PARTITION (dt='2026-06-01', hour=9) CONCATENATE;
ALTER TABLE bronze_radius PARTITION (dt='2026-06-01', hour=9) CONCATENATE;
-- For ACID/transactional tables instead, run major compaction:
-- ALTER TABLE <tbl> PARTITION (...) COMPACT 'MAJOR';

-- Rebuild MVs after new data lands (or use ALTER MATERIALIZED VIEW ... REBUILD):
-- ALTER MATERIALIZED VIEW mv_hourly_app_geo REBUILD;
