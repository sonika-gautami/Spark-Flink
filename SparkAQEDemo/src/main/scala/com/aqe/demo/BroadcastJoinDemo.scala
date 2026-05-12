package com.aqe.demo

import com.aqe.metrics.DemoMetricsRegistry
import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * BroadcastJoinDemo — demonstrates AQE's runtime plan rewrite from
 * SortMergeJoin → BroadcastHashJoin.
 *
 * ── How it works ──────────────────────────────────────────────────────────────
 * 1. Static planning: autoBroadcastJoinThreshold = -1, so the planner cannot
 *    know the build-side size at plan time → it emits SortMergeJoin.
 * 2. At execution time, AQE sees the actual size of 'dimTable' after its shuffle
 *    stage completes. It's tiny (< a few KB), so AQE rewrites the plan node to
 *    BroadcastHashJoin — eliminating the sort and the shuffle on the probe side.
 *
 * ── Where to see it on the UI ─────────────────────────────────────────────────
 *   Spark UI → SQL / DataFrame tab → click the query labelled "broadcast-join-demo"
 *   In the physical plan graph you will see:
 *     • BroadcastHashJoin (NOT SortMergeJoin) — AQE rewrote it at runtime
 *     • An "AQE" badge on the plan node
 *   The "Details" panel shows both the initial plan and the final AQE plan.
 */
object BroadcastJoinDemo extends LazyLogging {

  // Large fact table: 500k rows, 'category_id' spread across 100 distinct values.
  // At 200 shuffle partitions each partition holds ~2 500 rows → non-trivial shuffle.
  private val FactRows     = 500_000
  private val CategoryCount = 100

  // Small dimension table: 100 rows, one per category.
  // In-memory size ~ a few KB → AQE will decide to broadcast it.
  private val DimRows = CategoryCount

  def run(spark: SparkSession, batchId: Long): Unit = {
    import spark.implicits._

    logger.info(s"[Batch $batchId] ── BroadcastJoinDemo start ──")

    // Fact table: large, with skew-free distribution of category_id
    val factTable = spark.range(0, FactRows)
      .withColumn("category_id", (col("id") % CategoryCount).cast("int"))
      .withColumn("revenue",     (rand() * 1000).cast("double"))

    // Dimension table: tiny — AQE will broadcast this at runtime
    val dimTable = spark.range(0, DimRows)
      .withColumn("category_id",   col("id").cast("int"))
      .withColumn("category_name", concat(lit("category_"), col("id")))
      .cache()  // materialise so AQE can measure its byte size before the join

    dimTable.count()  // force cache population

    // Join — planner emits SortMergeJoin (broadcast disabled statically).
    // AQE rewrites to BroadcastHashJoin after seeing dimTable's runtime size.
    val result = factTable
      .join(dimTable, "category_id")
      .groupBy("category_name")
      .agg(
        count("*").as("order_count"),
        sum("revenue").as("total_revenue"),
      )

    val rowCount = result.count()

    // Update Prometheus gauge
    DemoMetricsRegistry.broadcastJoinRows.set(rowCount.toDouble)

    logger.info(
      s"[Batch $batchId] BroadcastJoinDemo: $rowCount category rows " +
        s"| Check SQL tab → 'BroadcastHashJoin' node (AQE rewrote SortMergeJoin)"
    )

    dimTable.unpersist()
  }
}
