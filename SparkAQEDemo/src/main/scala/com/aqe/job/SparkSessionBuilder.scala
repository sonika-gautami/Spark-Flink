package com.aqe.job

import com.aqe.config.AppConfig
import org.apache.spark.sql.SparkSession

/**
 * SparkSessionBuilder — all Spark config in one place.
 *
 * Key design decisions:
 *  - local[*] master: Spark UI still works at http://localhost:<ui-port>
 *  - AQE enabled with aggressive thresholds so effects show up on local data
 *  - Static broadcast join disabled (-1) so we can demonstrate AQE's *runtime*
 *    plan rewrite to BroadcastHashJoin (visible in SQL tab → "AQE" badge)
 */
object SparkSessionBuilder {



  def build(cfg: AppConfig): SparkSession = {
    val spark = SparkSession.builder()
      .appName("SparkAQEDemo")
      .master("local[*]")

      // ── Spark UI ──────────────────────────────────────────────────────────
      .config("spark.ui.port", cfg.sparkUiPort.toString)
      .config("spark.ui.enabled", "true")

      // ── Serialisation ─────────────────────────────────────────────────────
//      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
//      .config("spark.kryo.registrationRequired", "false")

      // ── Adaptive Query Execution ──────────────────────────────────────────
      // AQE has three effects we demo:
      //   1. Runtime BroadcastHashJoin substitution (replaces SortMergeJoin)
      //   2. Coalesce shuffle partitions (AQEShuffleRead node in physical plan)
      //   3. Skew join — hot partition is split into sub-partitions
      .config("spark.sql.adaptive.enabled",                               "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled",            "true")
      .config("spark.sql.adaptive.skewJoin.enabled",                      "true")

      // Shuffle partitions — start high so coalescing is obvious
      .config("spark.sql.shuffle.partitions", cfg.shufflePartitions.toString)

      // Advisory target size: AQE coalesces until each output partition ~ this size
      .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", cfg.advisoryPartitionSize)

      // Disable *static* broadcast join threshold so the planner picks SortMergeJoin
      // initially. AQE then rewrites to BroadcastHashJoin at runtime when it discovers
      // the build side is small — this is the plan change you see in the SQL UI tab.
      .config("spark.sql.autoBroadcastJoinThreshold", cfg.autoBroadcastThreshold)

      // Skew thresholds — deliberately tiny for local demo data.
      // A partition is "skewed" if size ≥ skewFactor × median AND ≥ skewThreshold.
      // AQE splits each skewed partition into sub-tasks and duplicates the matching
      // build-side partition to handle them independently (visible as extra tasks).
      .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor",               cfg.skewFactor.toString)
      .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",     cfg.skewThreshold)

      // ── Real-Time Mode ────────────────────────────────────────────────────
      // foreachBatch is not in the default RTM allowlist — disable the check so
      // we can run AQE demo queries inside each micro-batch while keeping RTM.
      .config("spark.sql.streaming.realTimeMode.allowlistCheck", "false")

      // ── Streaming graceful shutdown ───────────────────────────────────────
      .config("spark.streaming.stopGracefullyOnShutdown", "true")

      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark
  }
}
