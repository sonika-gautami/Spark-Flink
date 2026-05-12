package com.aqe.demo

import com.aqe.metrics.DemoMetricsRegistry
import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * CoalescePartitionsDemo — demonstrates AQE coalescing many small shuffle
 * output partitions into fewer, right-sized ones.
 *
 * ── How it works ──────────────────────────────────────────────────────────────
 * 1. spark.sql.shuffle.partitions = 200 (set globally).
 * 2. The groupBy triggers a shuffle producing 200 output partitions.
 * 3. Dataset is small (50 000 rows × a few bytes each → ~2-3 MB total).
 *    Each of the 200 partitions holds only ~10-15 KB — far below the
 *    advisoryPartitionSizeInBytes (1 MB).
 * 4. AQE's coalesce step merges consecutive small partitions until each
 *    merged partition approaches 1 MB → typically 1-5 output partitions
 *    instead of 200.
 *
 * ── Where to see it on the UI ─────────────────────────────────────────────────
 *   Spark UI → SQL / DataFrame tab → click "coalesce-demo"
 *   Physical plan will show an 'AQEShuffleRead' node.
 *   The node tooltip shows:
 *     "partitionSpecs: CoalescedPartitionSpec(...)"
 *   Stages tab: the last stage will have far fewer tasks than the shuffle stage.
 *
 *   Console output also prints before/after partition counts.
 */
object CoalescePartitionsDemo extends LazyLogging {

  private val TotalRows  = 50_000
  private val GroupCount = 5  // only 5 distinct groups → 5 non-empty partitions

  def run(spark: SparkSession, batchId: Long): Unit = {
    import spark.implicits._

    logger.info(s"[Batch $batchId] ── CoalescePartitionsDemo start ──")

    // Repartition to 200 partitions explicitly, then aggregate.
    // After the shuffle, 195 of the 200 partitions will be nearly empty
    // (only 5 groups exist) → AQE has maximum coalescing opportunity.
    val df = spark.range(0, TotalRows)
      .repartition(200)
      .withColumn("group_key", (col("id") % GroupCount).cast("int"))
      .withColumn("amount",    (rand() * 500).cast("double"))
      .groupBy("group_key")
      .agg(
        count("*").as("cnt"),
        sum("amount").as("total"),
        avg("amount").as("avg_amount"),
      )

    // Collect triggers execution — AQE coalescing happens here
    val rows = df.collect()

    // Partitions of the final RDD (post-coalesce)
    val finalPartitions = df.rdd.getNumPartitions

    DemoMetricsRegistry.coalesceBeforePartitions.set(200)
    DemoMetricsRegistry.coalesceAfterPartitions.set(finalPartitions.toDouble)

    logger.info(
      s"[Batch $batchId] CoalescePartitionsDemo: shuffle partitions 200 → $finalPartitions " +
        s"(${rows.length} groups collected) " +
        s"| Check SQL tab → 'AQEShuffleRead' node with CoalescedPartitionSpec"
    )
  }
}
