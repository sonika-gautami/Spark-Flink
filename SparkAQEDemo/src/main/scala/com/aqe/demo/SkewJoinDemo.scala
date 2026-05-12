package com.aqe.demo

import com.aqe.metrics.DemoMetricsRegistry
import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * SkewJoinDemo — demonstrates AQE's skew join handler splitting a hot partition
 * into multiple sub-partitions to eliminate stragglers.
 *
 * ── Data skew setup ───────────────────────────────────────────────────────────
 * Left table (skewed):  200 000 rows, 90% carry join_key = 0 (the "hot" key).
 *                       The remaining 10% are spread across keys 1-19.
 * Right table (uniform): 20 rows, one per key 0-19.
 *
 * After the join shuffle, the partition holding join_key = 0 from the left side
 * will be ~90× larger than the average partition — a classic straggler.
 *
 * ── How AQE fixes it ──────────────────────────────────────────────────────────
 * 1. AQE detects the skewed partition during the shuffle read phase
 *    (size ≥ skewedPartitionFactor × median AND ≥ skewedPartitionThresholdInBytes).
 * 2. It splits the hot partition into N sub-partitions (split by shuffle map id).
 * 3. For each sub-partition it duplicates the corresponding right-side data
 *    (the right side is small — just key 0 from the uniform table).
 * 4. All sub-tasks run in parallel → no single straggler holds up the stage.
 *
 * ── Where to see it on the UI ─────────────────────────────────────────────────
 *   Spark UI → SQL / DataFrame tab → click "skew-join-demo"
 *   Physical plan: look for the 'SortMergeJoin' node annotated with
 *     "isSkewJoin = true"
 *   AQEShuffleRead nodes above the join will show:
 *     "partitionSpecs: SkewedPartitionSpec(...)" for the hot partition.
 *   Stages tab: the join stage will have MORE tasks than shuffle.partitions
 *     because the hot partition was split — you can see the extra tasks there.
 */
object SkewJoinDemo extends LazyLogging {

  private val LeftRows    = 200_000
  private val HotKeyShare = 0.90   // 90% of rows carry join_key = 0
  private val KeyCount    = 20

  def run(spark: SparkSession, batchId: Long): Unit = {
    import spark.implicits._

    logger.info(s"[Batch $batchId] ── SkewJoinDemo start ──")

    val hotRowCount = (LeftRows * HotKeyShare).toLong

    // Left table: heavily skewed — 90% of rows have join_key = 0
    val leftSkewed = spark.range(0, LeftRows)
      .withColumn(
        "join_key",
        when(col("id") < hotRowCount, lit(0))
          .otherwise((col("id") % KeyCount + 1).cast("int")),
      )
      .withColumn("val_a", (rand() * 1000).cast("double"))

    // Right (build) table: uniform, 20 rows, one per key
    // This stays as SortMergeJoin because it's still above autoBroadcastJoinThreshold=-1
    // for static planning. AQE handles the skew, not by broadcasting.
    val rightUniform = spark.range(0, KeyCount)
      .withColumn("join_key", col("id").cast("int"))
      .withColumn("val_b",    (col("id") * 100).cast("double"))
      .cache()

    rightUniform.count()  // force cache

    // Join on the skewed key — AQE detects and splits the hot partition
    val result = leftSkewed
      .join(rightUniform, "join_key")
      .groupBy("join_key")
      .agg(
        count("*").as("row_count"),
        sum("val_a").as("total_val_a"),
      )
      .orderBy("join_key")

    val rows = result.collect()

    val hotKeyRows = rows.find(r => r.getAs[Int]("join_key") == 0).map(_.getAs[Long]("row_count")).getOrElse(0L)
    val nonHotMax  = rows.filter(r => r.getAs[Int]("join_key") != 0).map(_.getAs[Long]("row_count")).maxOption.getOrElse(0L)

    DemoMetricsRegistry.skewJoinTotalRows.set(rows.map(_.getAs[Long]("row_count")).sum.toDouble)
    DemoMetricsRegistry.skewJoinHotKeyRows.set(hotKeyRows.toDouble)

    logger.info(
      s"[Batch $batchId] SkewJoinDemo: hot key (0) → $hotKeyRows rows, " +
        s"max non-hot key → $nonHotMax rows (skew ratio ~${hotKeyRows / math.max(nonHotMax, 1)}×) " +
        s"| Check SQL tab → SortMergeJoin with 'isSkewJoin=true' + SkewedPartitionSpec in AQEShuffleRead"
    )

    rightUniform.unpersist()
  }
}
