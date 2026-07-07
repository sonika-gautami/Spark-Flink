package com.ntt.traffic

import org.apache.spark.sql.types._

/**
 * Schemas + tunables for the pipeline.
 *
 * ⚠️ ASSUMPTION: field names below are reconstructed from the design discussion,
 * not from a confirmed production contract. Adjust to your real Kafka payloads /
 * RADIUS attribute mapping (RFC 2866) and flow (IPFIX/DPI) record before running.
 */
object Schemas {

  // ---- Tunables (override via spark-submit --conf or args) ----
  val WindowDuration   = "10 minutes"
  val WindowSeconds    = 600L                 // used for throughput = bytes / window_seconds
  val MaxSessionMillis = 12L * 60 * 60 * 1000 // safety cap to close RADIUS sessions with no Stop

  // ---- Hive table names ----
  val TblBronzeFlow    = "bronze_flow"
  val TblBronzeRadius  = "bronze_radius"
  val TblDimTower      = "dim_tower"
  val TblDimSubscriber = "dim_subscriber"
  val TblGold          = "gold_traffic_10min"
  val TblGoldMsisdnBm  = "gold_traffic_10min_msisdn_bm"

  // ---- Source A: RADIUS accounting (low volume) ----
  // event_type maps to RADIUS Acct-Status-Type: Start | Stop | Interim-Update
  val RadiusSchema: StructType = StructType(Seq(
    StructField("acct_session_id", StringType),  // Acct-Session-Id  (the session key)
    StructField("user_name",       StringType),  // User-Name        (subscriber id)
    StructField("framed_ip",       StringType),  // Framed-IP-Address(assigned IP)
    StructField("event_type",      StringType),  // Acct-Status-Type
    StructField("event_ts",        TimestampType),
    StructField("msisdn",          StringType),  // Calling-Station-Id
    StructField("imsi",            StringType),  // 3GPP-IMSI
    StructField("imei",            StringType),  // 3GPP-IMEISV
    StructField("apn",             StringType),  // Called-Station-Id
    StructField("cell_id",         StringType),  // 3GPP-User-Location-Info
    StructField("rat_type",        StringType)   // 3GPP-RAT-Type
  ))

  // ---- Source B: Flow / DPI (high volume) ----
  val FlowSchema: StructType = StructType(Seq(
    StructField("src_ip",     StringType),       // subscriber-side IP -> joins RADIUS framed_ip
    StructField("dst_ip",     StringType),
    StructField("src_port",   IntegerType),
    StructField("dst_port",   IntegerType),
    StructField("protocol",   StringType),
    StructField("up_bytes",   LongType),
    StructField("down_bytes", LongType),
    StructField("up_packets", LongType),
    StructField("down_packets", LongType),
    StructField("flow_ts",    TimestampType),
    StructField("url",        StringType),
    StructField("app",        StringType),
    StructField("content_type", StringType),
    StructField("http_status",  IntegerType),
    StructField("user_agent",   StringType)
  ))

  // ---- Tower metadata (one-time file) ----
  val TowerSchema: StructType = StructType(Seq(
    StructField("cell_id",     StringType),
    StructField("lat",         DoubleType),
    StructField("lon",         DoubleType),
    StructField("region",      StringType),
    StructField("country",     StringType),
    StructField("province",    StringType),
    StructField("city",        StringType),
    StructField("postal_code", StringType)
  ))

  // ---- 10-min aggregation grain (dimensions used in groupBy) ----
  // NOTE: geo (lat/lon/city/province/country/region/postal_code) are carried as
  // ATTRIBUTES of cell_id via first(...), NOT grouping keys (they are functionally
  // dependent on cell_id; grouping by lat/lon would fragment/explode the cube).
  val GroupDims: Seq[String] = Seq(
    "browser", "fqdn", "url_category", "host", "app",
    "protocol", "os", "device_type", "apn", "cell_id"
  )
}
