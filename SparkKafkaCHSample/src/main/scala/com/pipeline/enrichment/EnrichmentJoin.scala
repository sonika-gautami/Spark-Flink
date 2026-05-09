package com.pipeline.enrichment

import com.pipeline.config.{PipelineConfig, Schemas}
import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.{DataFrame, SparkSession, functions => F}

/**
 * Stage 2 — Enrich streaming records with metadata via broadcast join.
 *
 * Broadcast join rationale:
 *   - User metadata table is typically < 200 MB (millions of users, a few columns)
 *   - Event type table is tiny (< 1 KB)
 *   - Broadcasting avoids a shuffle join, which at 200k/sec would add ~80ms latency
 *     per microbatch and produce significant GC pressure.
 *
 * Refresh strategy:
 *   - Metadata is re-read from the source (S3 parquet / JDBC dim table) every
 *     `refreshIntervalBatches` microbatches inside foreachBatch if freshness matters.
 *   - For truly static metadata, load once at job start and broadcast permanently.
 *   - For metadata changing < 5 min, use streaming-static join with readStream on
 *     the dim table — but be aware this adds another streaming query to manage.
 *
 * Skew handling:
 *   - If a small number of user_ids dominate (e.g. bot traffic), the broadcast
 *     join is skew-safe because every executor has a full copy of the dim table.
 *   - The risk is memory: if userMetaDf exceeds spark.broadcast.blockSize (8MB default),
 *     Spark falls back to a sort-merge join. Increase spark.broadcast.blockSize
 *     or filter columns before broadcasting.
 */
object EnrichmentJoin extends LazyLogging {

  /**
   * Load metadata tables from a static source (parquet on S3 or a JDBC dim table).
   * In production these are replaced with your actual dim table readers.
   *
   * Returns (userMetaDf, eventMetaDf) — both are small DataFrames suitable for broadcast.
   */
  def loadMetadataTables(spark: SparkSession, cfg: PipelineConfig): (DataFrame, DataFrame) = {
    val userMetaDf = spark.read
      .schema(Schemas.userMetaSchema)
      .parquet(cfg.userMetaPath)
      .cache() // pin in executor memory — it's small

    val eventMetaDf = spark.read
      .schema(Schemas.eventMetaSchema)
      .parquet(cfg.eventMetaPath)
      .cache()

    // Avoid .count() here in production: it can be expensive for large dims and it
    // introduces extra startup latency. Cache will materialize naturally on first use.
    logger.info(s"Loaded user metadata from:  ${cfg.userMetaPath}")
    logger.info(s"Loaded event metadata from: ${cfg.eventMetaPath}")

    (userMetaDf, eventMetaDf)
  }

  /**
   * Apply broadcast joins to enrich each event with dimensional metadata.
   *
   * @param df        Filtered streaming DataFrame
   * @param userMeta  User dimension table (small — will be broadcast)
   * @param eventMeta Event type dimension table (tiny — will be broadcast)
   * @return Enriched DataFrame with region, user_tier, event_category, revenue_flag
   */
  def apply(
             df: DataFrame,
             userMeta: DataFrame,
             eventMeta: DataFrame,
           ): DataFrame = {

    df
      // ── User metadata join ─────────────────────────────────
      // F.broadcast() wraps the dim table so Spark ships it to executors
      // instead of shuffling the main stream.
      .join(F.broadcast(userMeta), Seq("user_id"), joinType = "left")
      // ── Event type metadata join ───────────────────────────
      .join(F.broadcast(eventMeta), Seq("event_type"), joinType = "left")
      // ── Fill missing enrichment with safe defaults ─────────
      // A missing region means the user signed up before we tracked regions —
      // "unknown" is honest and lets downstream aggregations still count the event.
      .withColumn("region", F.coalesce(F.col("region"), F.lit("unknown")))
      .withColumn("user_tier", F.coalesce(F.col("user_tier"), F.lit("free")))
      .withColumn("event_category", F.coalesce(F.col("event_category"), F.lit("other")))
      .withColumn("revenue_flag", F.coalesce(F.col("revenue_flag"), F.lit(false)))
  }
}
