package com.pipeline.aggregate

import com.pipeline.config.PipelineConfig
import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.{DataFrame, functions => F}


/**
 * Stage 4 — Window aggregation with watermark-based late record handling.
 *
 * ── Event time vs processing time ────────────────────────────────────────
 * We aggregate on event_time (producer wall-clock), NOT on the Kafka
 * ingest timestamp or Spark processing time.
 *
 * Why? Because we care about *when the event happened*, not when it
 * arrived at Kafka or when Spark processed it. A network blip can delay
 * a batch of events by minutes — grouping them by processing time would
 * put them in the wrong window.
 *
 * ── Watermark mechanics ───────────────────────────────────────────────────
 * withWatermark("event_time", "10 minutes") tells Spark:
 *   1. Track max_event_time_seen across all received events.
 *      2. The watermark is: max_event_time_seen − 10 minutes.
 *      3. A window is "open" (still accepting records) as long as:
 *      window_end > watermark
 *      4. When watermark advances past window_end, the window is "closed":
 *      - Its aggregated row is emitted (outputMode = append)
 *      - Its state is evicted from RocksDB (preventing unbounded growth)
 *        5. Records arriving after their window closes are DROPPED SILENTLY.
 *        Monitor spark_watermark_lag_sec and alert if it approaches 10 minutes
 *        (means late record storm → some events will be dropped).
 *
 * ── Output mode: append ──────────────────────────────────────────────────
 * "append" means a window row is emitted ONCE — after its window closes.
 * This is what we want for downstream sinks (Kafka consumers and ClickHouse
 * don't need to handle window updates, only final results).
 *
 * Alternative: "update" emits partial results on every microbatch.
 * Use this only if you need near-real-time partial counts — but then your
 * ClickHouse table must use ReplacingMergeTree and the Kafka consumers
 * must handle repeated keys for the same window.
 *
 * ── Tumbling vs sliding windows ──────────────────────────────────────────
 * F.window(col, "5 minutes")                → tumbling (no overlap)
 * F.window(col, "5 minutes", "1 minute")    → sliding (5 windows per event)
 * Sliding windows multiply state size by (window/slide ratio). Use tumbling
 * unless the business requirement explicitly needs overlap.
 */
object WindowAggregator extends LazyLogging {

  /**
   * Apply watermarked window aggregation.
   *
   * @param df  Flattened streaming DataFrame (one row per line item)
   * @param cfg Pipeline configuration (window duration, watermark delay)
   * @return Aggregated DataFrame (one row per window × user_id × event_type × region)
   */
  def apply(df: DataFrame, cfg: PipelineConfig): DataFrame = {
    df
      // ── WATERMARK — must be declared before groupBy ──────
      // This is the critical line for late record handling.
      // Remove it and the state store grows without bound → OOM.
      .withWatermark("event_time", cfg.watermarkDelay)
      // ── GROUP BY window + business dimensions ────────────
      .groupBy(
        F.window(F.col("event_time"), cfg.windowDuration), // tumbling window
        // F.window(F.col("event_time"), cfg.windowDuration, "1 Minute"), // sliding window
        F.col("user_id"),
        F.col("event_type"),
        F.col("region"),
      )
      // ── AGGREGATIONS ──────────────────────────────────────
      .agg(
        // Count of events (not items — one event can have many items after explode)
        F.countDistinct("event_id").alias("total_events"),
        // Sum of all line revenues across all items in all events in this window
        F.sum(F.coalesce(F.col("line_revenue"), F.lit(0.0))).alias("total_revenue"),
        // Sum of item quantities (null-safe)
        F.sum(F.coalesce(F.col("item_quantity"), F.lit(0))).alias("total_items_sold"),
      )
      // ── FLATTEN window struct → separate columns ──────────
      .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("user_id"),
        F.col("event_type"),
        F.col("region"),
        F.col("total_events"),
        F.col("total_revenue"),
        F.col("total_items_sold"),
      )
  }
}
