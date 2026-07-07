package com.ntt.traffic

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * Batch enrichment + 10-minute aggregation.
 *
 * Reads one (dt, hour) slice of bronze, attributes flow -> user via a broadcast
 * temporal join against RADIUS sessions, enriches with tower geo, derives dims,
 * then writes:
 *   - gold_traffic_10min          : metrics + exact unique-user count (from bitmap)
 *   - gold_traffic_10min_msisdn_bm: one RoaringBitmap of msisdn_id per group_id
 *
 * Run (via spark-operator, see k8s yaml):
 *   EnrichmentBatchJob <dt=YYYY-MM-DD> <hour=0..23>
 */
object EnrichmentBatchJob {

  def main(args: Array[String]): Unit = {
    require(args.length >= 2, "usage: EnrichmentBatchJob <dt YYYY-MM-DD> <hour 0..23>")
    val dt   = args(0)
    val hour = args(1).toInt

    val spark = SparkSession.builder()
      .appName(s"enrichment-$dt-$hour")
      .enableHiveSupport()
      // AQE skew handling: the join on src_ip/cell_id is the prime skew source.
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      // target output file/partition size so we land ~128MB-1GB ORC files, not tiny ones
      .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "256m")
      .config("spark.sql.files.maxPartitionBytes", "256m")
      // broadcast the small RADIUS-session / tower / subscriber dims (raise if they grow)
      .config("spark.sql.autoBroadcastJoinThreshold", (64L * 1024 * 1024).toString)
      // CBO so join order/size estimates use the stats we ANALYZE after each write
      .config("spark.sql.cbo.enabled", "true")
      .config("spark.sql.cbo.joinReorder.enabled", "true")
      .getOrCreate()

    RoaringUDAF.register(spark)

    try {
      val gold = buildGold(spark, dt, hour)
      writeOutputs(spark, gold)
    } finally {
      spark.stop()
    }
  }

  /** Core transformation, separated so it is unit-testable without Hive I/O. */
  def buildGold(spark: SparkSession, dt: String, hour: Int): DataFrame = {
    import spark.implicits._

    // 1. RADIUS sessions (small) -> broadcast
    val radius   = spark.table(Schemas.TblBronzeRadius).where($"dt" === dt && $"hour" === hour)
    val sessions = SessionBuilder.build(spark, radius)

    // 2. flow slice (high volume)
    val flow = spark.table(Schemas.TblBronzeFlow).where($"dt" === dt && $"hour" === hour)

    // 3. temporal attribution join (ip equi + time-range), broadcast small side
    val attributed = flow.join(
      broadcast(sessions),
      flow("src_ip") === sessions("framed_ip") &&
        flow("flow_ts") >= sessions("session_start") &&
        flow("flow_ts") <= sessions("session_end"),
      "left"
    )

    // 4. tower geo (small) -> broadcast on cell_id
    val tower = spark.table(Schemas.TblDimTower)
    val withGeo = attributed.join(broadcast(tower), Seq("cell_id"), "left")

    // 5. subscriber dictionary: msisdn -> dense int id (for the bitmap)
    val subs = spark.table(Schemas.TblDimSubscriber) // (msisdn, msisdn_id)
    val withId = withGeo.join(broadcast(subs), Seq("msisdn"), "left")

    // 6. derive dimensions
    val enriched = withId
      .withColumn("host",         Dimensions.host($"url"))
      .withColumn("fqdn",         Dimensions.fqdn($"url"))
      .withColumn("browser",      Dimensions.browser($"user_agent"))
      .withColumn("os",           Dimensions.os($"user_agent"))
      .withColumn("device_type",  Dimensions.deviceType($"user_agent"))
      .withColumn("url_category", lit("uncategorized")) // TODO: broadcast lookup join
      .withColumn("w",            window($"flow_ts", Schemas.WindowDuration))

    val dimCols: Seq[Column] = Schemas.GroupDims.map(col)

    // 7. aggregate to 10-min grain
    val agg = enriched
      .groupBy(($"w" +: dimCols): _*)
      .agg(
        sum("up_bytes").as("total_up_bytes"),
        sum("down_bytes").as("total_down_bytes"),
        (sum("up_bytes") + sum("down_bytes")).as("total_bytes"),
        sum("up_packets").as("total_up_packets"),
        sum("down_packets").as("total_down_packets"),
        count(lit(1)).as("flow_count"),
        // geo carried as attributes of cell_id (NOT grouped)
        first("lat", ignoreNulls = true).as("lat"),
        first("lon", ignoreNulls = true).as("lon"),
        first("city", ignoreNulls = true).as("city"),
        first("province", ignoreNulls = true).as("province"),
        first("country", ignoreNulls = true).as("country"),
        first("region", ignoreNulls = true).as("region"),
        first("postal_code", ignoreNulls = true).as("postal_code"),
        // distinct counts: sessions/ips approximate (swap to HLL sketches if you need rollups);
        // users are EXACT + reaggregatable via the bitmap (built below).
        approx_count_distinct("acct_session_id").as("uniq_sessions"),
        approx_count_distinct("src_ip").as("uniq_ips"),
        // FILTER excludes unattributed flows (null id) so they don't pollute the set
        expr("rb_build(msisdn_id) FILTER (WHERE msisdn_id IS NOT NULL)").as("uniq_users_bitmap")
      )
      .withColumn("window_start", $"w.start")
      .withColumn("up_throughput_Bps",   ($"total_up_bytes"   / lit(Schemas.WindowSeconds)))
      .withColumn("down_throughput_Bps", ($"total_down_bytes" / lit(Schemas.WindowSeconds)))
      .withColumn("total_throughput_Bps",($"total_bytes"      / lit(Schemas.WindowSeconds)))
      .withColumn("uniq_users", expr("rb_cardinality(uniq_users_bitmap)"))
      // surrogate group_id = stable hash of (window + all dims) -> links gold <-> bitmap table
      .withColumn("group_id", xxhash64(($"window_start" +: dimCols): _*))
      .withColumn("dt",   lit(dt))
      .withColumn("hour", lit(hour))

    agg.drop("w")
  }

  private def writeOutputs(spark: SparkSession, gold: DataFrame): Unit = {
    gold.persist()

    val nBuckets = 16   // bucket on group_id so the gold <-> bitmap join is a bucketed join

    // gold cube (metrics) — no bitmap column here
    gold.drop("uniq_users_bitmap")
      .write.format("orc").mode("overwrite")
      .option("compression", "zstd")
      // ORC bloom filters on the high-cardinality filter columns -> stripe skipping
      .option("orc.bloom.filter.columns", "cell_id,host,fqdn")
      .option("orc.bloom.filter.fpp", "0.05")
      // cap rows/file so we don't emit tiny files (tune to your row width)
      .option("maxRecordsPerFile", 5000000)
      .partitionBy("dt", "hour")
      .bucketBy(nBuckets, "group_id").sortBy("group_id")
      .saveAsTable(Schemas.TblGold)

    // sibling: one RoaringBitmap of unique msisdn_id per group_id
    gold.select("group_id", "uniq_users_bitmap", "dt", "hour")
      .write.format("orc").mode("overwrite")
      .option("compression", "zstd")
      .option("orc.bloom.filter.columns", "group_id")
      .partitionBy("dt", "hour")
      .bucketBy(nBuckets, "group_id").sortBy("group_id")
      .saveAsTable(Schemas.TblGoldMsisdnBm)

    // refresh stats so Spark CBO + downstream Hive/Trino CBO pick good plans
    analyze(spark, Schemas.TblGold,
      cols = Seq("group_id", "cell_id", "app", "host", "fqdn", "country", "province"))
    analyze(spark, Schemas.TblGoldMsisdnBm, cols = Seq("group_id"))

    gold.unpersist()
  }

  /** ANALYZE for partition + column stats (CBO needs these to be fresh). */
  private def analyze(spark: SparkSession, table: String, cols: Seq[String]): Unit = {
    spark.sql(s"ANALYZE TABLE $table COMPUTE STATISTICS")
    if (cols.nonEmpty)
      spark.sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR COLUMNS ${cols.mkString(", ")}")
  }
}

/*
 * ⚠️ BUCKETING CROSS-ENGINE CAVEAT (no fabrication — flagging a real rough edge):
 *   Spark's bucketBy uses Spark's own (Murmur3) hashing, which is NOT compatible with
 *   Hive's bucket hashing. So:
 *     - Spark-side reads/joins of these tables DO get bucket pruning + bucketed joins.
 *     - Hive / Trino will generally NOT recognize the buckets for pruning.
 *   If you need Hive/Trino bucket pruning, create the bucketed tables in Hive DDL
 *   (CLUSTERED BY ... INTO N BUCKETS) and INSERT via Hive, or accept Spark-only benefit.
 *   Partition pruning, ORC bloom filters, and ZSTD work across all engines regardless.
 */
