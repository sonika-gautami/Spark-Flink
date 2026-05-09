package com.pipeline.config

import org.apache.spark.sql.types._

/**
 * Schemas — single source of truth for all StructType definitions.
 *
 * Keeping schemas here (rather than inlined in transform functions)
 * means schema evolution is a one-file change, and tests can import
 * canonical schemas without duplicating them.
 */
object Schemas {

  // ── Raw event from Kafka value (JSON) ─────────────────────
  val itemSchema: StructType = StructType(Seq(
    StructField("item_id", StringType, nullable = true),
    StructField("quantity", IntegerType, nullable = true),
    StructField("price", DoubleType, nullable = true),
  ))

  val rawEventSchema: StructType = StructType(Seq(
    StructField("event_id", StringType, nullable = false),
    StructField("user_id", StringType, nullable = false),
    StructField("event_type", StringType, nullable = false),
    // event_time is the producer-side wall-clock timestamp — used as watermark column
    StructField("event_time", TimestampType, nullable = false),
    // items is the array field we will explode in Stage 3
    StructField("items", ArrayType(itemSchema, containsNull = true), nullable = true),
    StructField("properties", StringType, nullable = true), // raw JSON blob
  ))

  // ── Enrichment metadata (broadcast tables) ─────────────────
  val userMetaSchema: StructType = StructType(Seq(
    StructField("user_id", StringType, nullable = false),
    StructField("region", StringType, nullable = true),
    StructField("user_tier", StringType, nullable = true),
  ))

  val eventMetaSchema: StructType = StructType(Seq(
    StructField("event_type", StringType, nullable = false),
    StructField("event_category", StringType, nullable = true),
    StructField("revenue_flag", BooleanType, nullable = true),
  ))

  // ── Aggregated result written to sinks ────────────────────
  val aggregatedSchema: StructType = StructType(Seq(
    StructField("window_start", TimestampType, nullable = false),
    StructField("window_end", TimestampType, nullable = false),
    StructField("user_id", StringType, nullable = false),
    StructField("event_type", StringType, nullable = false),
    StructField("region", StringType, nullable = true),
    StructField("total_events", LongType, nullable = false),
    StructField("total_revenue", DoubleType, nullable = false),
    StructField("total_items_sold", LongType, nullable = false),
  ))
}
