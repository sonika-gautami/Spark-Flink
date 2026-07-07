-- ============================================================================
-- Hive DDL — Telecom Traffic Analytics Pipeline (optimized)
-- ORC + ZSTD, partitioned by (dt, hour), bucketed + bloom-filtered.
-- ⚠️ Confirm your Hive/engine version supports the ZSTD ORC codec.
-- ⚠️ Bucket counts here are for HIVE-NATIVE inserts. Spark writes use Spark
--    hashing (see EnrichmentBatchJob caveat) — Hive/Trino bucket pruning needs
--    the data inserted via Hive into these CLUSTERED tables.
-- ============================================================================

CREATE DATABASE IF NOT EXISTS ntt_traffic;
USE ntt_traffic;

-- ---- Bronze: raw landed (written by StreamingIngestJob) ----
-- bloom on the join key (framed_ip / src_ip) helps the temporal join + dynamic filtering.
CREATE TABLE IF NOT EXISTS bronze_radius (
  acct_session_id STRING, user_name STRING, framed_ip STRING,
  event_type STRING, event_ts TIMESTAMP,
  msisdn STRING, imsi STRING, imei STRING, apn STRING, cell_id STRING, rat_type STRING
) PARTITIONED BY (dt STRING, hour INT)
STORED AS ORC
TBLPROPERTIES (
  'orc.compress'='ZSTD',
  'orc.bloom.filter.columns'='framed_ip,acct_session_id',
  'orc.bloom.filter.fpp'='0.05',
  'orc.create.index'='true'
);

CREATE TABLE IF NOT EXISTS bronze_flow (
  src_ip STRING, dst_ip STRING, src_port INT, dst_port INT, protocol STRING,
  up_bytes BIGINT, down_bytes BIGINT, up_packets BIGINT, down_packets BIGINT,
  flow_ts TIMESTAMP, url STRING, app STRING, content_type STRING,
  http_status INT, user_agent STRING
) PARTITIONED BY (dt STRING, hour INT)
STORED AS ORC
TBLPROPERTIES (
  'orc.compress'='ZSTD',
  'orc.bloom.filter.columns'='src_ip',
  'orc.bloom.filter.fpp'='0.05',
  -- larger stripes for the high-volume fact table -> better scan throughput
  'orc.stripe.size'='268435456',
  'orc.row.index.stride'='10000'
);

-- ---- Dimensions ----
CREATE TABLE IF NOT EXISTS dim_tower (
  cell_id STRING, lat DOUBLE, lon DOUBLE, region STRING,
  country STRING, province STRING, city STRING, postal_code STRING
) STORED AS ORC
TBLPROPERTIES ('orc.compress'='ZSTD', 'orc.bloom.filter.columns'='cell_id');

-- The ONLY place raw MSISDN lives. Lock down with Ranger/LF column masking.
-- Bucketed by msisdn_id: the bitmap-decode query joins on msisdn_id at scale.
CREATE TABLE IF NOT EXISTS dim_subscriber (
  msisdn STRING, msisdn_id INT
)
CLUSTERED BY (msisdn_id) SORTED BY (msisdn_id) INTO 32 BUCKETS
STORED AS ORC
TBLPROPERTIES ('orc.compress'='ZSTD', 'orc.bloom.filter.columns'='msisdn,msisdn_id');

-- ---- Gold: denormalized 10-min cube (geo carried as attributes of cell_id) ----
-- Partition: dt,hour (coarse prune). Bucket: group_id (links to bitmap; bucketed join).
-- Bloom: high-cardinality filter columns for stripe skipping.
CREATE TABLE IF NOT EXISTS gold_traffic_10min (
  group_id BIGINT, window_start TIMESTAMP,
  browser STRING, fqdn STRING, url_category STRING, host STRING, app STRING,
  protocol STRING, os STRING, device_type STRING, apn STRING, cell_id STRING,
  lat DOUBLE, lon DOUBLE, city STRING, province STRING, country STRING,
  region STRING, postal_code STRING,
  total_up_bytes BIGINT, total_down_bytes BIGINT, total_bytes BIGINT,
  total_up_packets BIGINT, total_down_packets BIGINT, flow_count BIGINT,
  up_throughput_Bps DOUBLE, down_throughput_Bps DOUBLE, total_throughput_Bps DOUBLE,
  uniq_users BIGINT, uniq_sessions BIGINT, uniq_ips BIGINT
)
PARTITIONED BY (dt STRING, hour INT)
CLUSTERED BY (group_id) SORTED BY (group_id) INTO 16 BUCKETS
STORED AS ORC
TBLPROPERTIES (
  'orc.compress'='ZSTD',
  'orc.bloom.filter.columns'='cell_id,host,fqdn,app',
  'orc.bloom.filter.fpp'='0.05',
  'orc.create.index'='true'
);

-- ---- Sibling: the unique-MSISDN sets, one RoaringBitmap(msisdn_id) per group ----
-- Same bucketing as gold so gold ⋈ bitmap on group_id is a bucketed (SMB) join.
CREATE TABLE IF NOT EXISTS gold_traffic_10min_msisdn_bm (
  group_id BIGINT, msisdn_bitmap BINARY
)
PARTITIONED BY (dt STRING, hour INT)
CLUSTERED BY (group_id) SORTED BY (group_id) INTO 16 BUCKETS
STORED AS ORC
TBLPROPERTIES ('orc.compress'='ZSTD', 'orc.bloom.filter.columns'='group_id');
