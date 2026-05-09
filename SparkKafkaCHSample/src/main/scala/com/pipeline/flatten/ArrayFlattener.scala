package com.pipeline.flatten

import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.{DataFrame, functions => F}

/**
 * Stage 3 — Flatten (denormalise) the `items` array field.
 *
 * Input row:  { event_id, user_id, items: [{item_id, qty, price}, ...] }
 * Output rows: one row per item in the array, with item fields promoted to top-level columns.
 *
 * Why explode_outer (not explode)?
 * explode()       → drops rows where items is null or empty
 * explode_outer() → keeps those rows with item_* columns set to null
 * We use explode_outer because a purchase event with no items is still a
 * valid event we want in the aggregate (total_events count should include it).
 *
 * After exploding, each row represents a single line item in a single event.
 * line_revenue = quantity × price for that line item.
 * The window aggregation (Stage 4) will sum line_revenue across all items
 * and all events in the window.
 *
 * Cardinality note:
 * If items arrays average 3 items, explode triples the downstream row count.
 * At 200k input events/sec → ~600k exploded rows/sec.
 * Ensure maxOffsetsPerTrigger and executor memory are sized accordingly.
 */
object ArrayFlattener extends LazyLogging {

  def apply(df: DataFrame): DataFrame = {
    df
      // Explode items array → one row per item (null arrays kept as one row with null item)
      .withColumn("item", F.explode_outer(F.col("items")))
      // Remove the original array column — it's now in the exploded rows
      .drop("items")
      // Promote nested item fields to top-level columns
      .withColumn("item_id", F.col("item.item_id"))
      .withColumn("item_quantity", F.col("item.quantity"))
      .withColumn("item_price", F.col("item.price"))
      // Remove the struct column now that fields are promoted
      .drop("item")
      // Compute line revenue — null-safe: if either qty or price is null, revenue = 0
      .withColumn(
        "line_revenue",
        F.when(
          F.col("item_quantity").isNotNull && F.col("item_price").isNotNull,
          F.col("item_quantity").cast("double") * F.col("item_price"),
        ).otherwise(F.lit(0.0)),
      )
  }
}
