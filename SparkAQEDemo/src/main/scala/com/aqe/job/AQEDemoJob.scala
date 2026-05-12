package com.aqe.job

import com.aqe.config.AppConfig
import com.aqe.demo.{BroadcastJoinDemo, CoalescePartitionsDemo, SkewJoinDemo}
import com.aqe.metrics.{AQEStreamingListener, DemoMetricsRegistry}
import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.streaming.Trigger

/**
 * AQEDemoJob — main entrypoint.
 *
 * ── Architecture ──────────────────────────────────────────────────────────────
 *
 *  ┌──────────────────────────────────────────────────────────────────────────┐
 *  │  rate source (1 000 rows/s)  ──►  writeStream.foreachBatch              │
 *  │                                       │                                  │
 *  │                                       ├─ BroadcastJoinDemo.run()         │
 *  │                                       ├─ CoalescePartitionsDemo.run()    │
 *  │                                       └─ SkewJoinDemo.run()              │
 *  └──────────────────────────────────────────────────────────────────────────┘
 *
 * The rate source keeps the streaming query alive so the Spark UI stays up.
 * foreachBatch fires on every micro-batch and runs the three AQE batch queries
 * inside it — those queries appear in the UI's SQL tab with their AQE-rewritten
 * physical plans.
 *
 * ── RealTime Mode ─────────────────────────────────────────────────────────────
 * Trigger.ProcessingTime("0 seconds") = "as-fast-as-possible" micro-batch mode.
 * Spark starts the next micro-batch immediately after the previous one finishes.
 * This is the closest to true real-time processing that still supports
 * foreachBatch and AQE (Trigger.Continuous does not support foreachBatch).
 *
 * ── How to run ────────────────────────────────────────────────────────────────
 *   sbt run
 *   (or)
 *   sbt assembly && java -jar target/scala-2.13/spark-aqe-demo-*-assembly.jar
 *
 * ── URLs printed on startup ───────────────────────────────────────────────────
 *   Spark UI:   http://localhost:4040
 *   Prometheus: http://localhost:8090/metrics
 */
object AQEDemoJob extends LazyLogging {

  def main(args: Array[String]): Unit = {

    val cfg   = AppConfig.load()
    val spark = SparkSessionBuilder.build(cfg)

    // ── Print access URLs ──────────────────────────────────────────────────
    val banner = "=" * 70
    println(banner)
    println(s"  Spark UI        →  http://localhost:${cfg.sparkUiPort}")
    println(s"  Spark UI (alt)  →  http://localhost:${cfg.sparkUiPort + 1}  (if 4040 was taken)")
    println(s"  Prometheus      →  http://localhost:${cfg.metricsPort}/metrics")
    println(banner)
    println()
    println("  AQE effects to look for in the SQL tab:")
    println("    1. BroadcastHashJoin     (was SortMergeJoin — AQE rewrote at runtime)")
    println("    2. AQEShuffleRead        (CoalescedPartitionSpec — many → few partitions)")
    println("    3. SortMergeJoin         (isSkewJoin=true) + SkewedPartitionSpec")
    println()
    println(banner)
    println()

    // ── Start Prometheus HTTP server ───────────────────────────────────────
    val metricsServer = DemoMetricsRegistry.startServer(cfg.metricsPort)

    // ── Register streaming listener BEFORE starting any queries ───────────
    spark.streams.addListener(new AQEStreamingListener())

    // ── Rate source — keeps the streaming query alive ──────────────────────
    // Generates (timestamp: Timestamp, value: Long) rows at the configured rate.
    val rateDf = spark.readStream
      .format("rate")
      .option("rowsPerSecond", cfg.rowsPerSecond)
      .load()

    // ── Streaming query: foreachBatch runs AQE demos each micro-batch ──────
    val streamingQuery = rateDf.writeStream
      .queryName("aqe-rate-stream")
      .foreachBatch { (batchDf: DataFrame, batchId: Long) =>
        val inputRows = batchDf.count()
        logger.info(s"[Batch $batchId] rate-source input rows: $inputRows — running AQE demos...")

        val t0 = System.currentTimeMillis()

        // Each demo runs a self-contained batch query with AQE enabled.
        // The query appears in Spark UI → SQL tab with its AQE physical plan.
        BroadcastJoinDemo.run(spark, batchId)
        CoalescePartitionsDemo.run(spark, batchId)
        SkewJoinDemo.run(spark, batchId)

        val elapsedMs = System.currentTimeMillis() - t0
        DemoMetricsRegistry.batchesTotal.inc()
        DemoMetricsRegistry.batchDurationMs.set(elapsedMs.toDouble)

        logger.info(s"[Batch $batchId] All demos done in ${elapsedMs}ms")
      }
      // RealTime Mode: trigger immediately after each micro-batch completes.
      // Change to e.g. Trigger.ProcessingTime("15 seconds") to slow the cycle.
      .trigger(Trigger.ProcessingTime(cfg.triggerInterval))
      .option("checkpointLocation", cfg.checkpointLocation)
      .start()

    logger.info(s"Streaming query started: id=${streamingQuery.id} name=${streamingQuery.name}")

    // ── Graceful shutdown ──────────────────────────────────────────────────
    sys.addShutdownHook {
      logger.info("Shutdown signal received — stopping gracefully...")
      streamingQuery.stop()
      metricsServer.close()
      spark.stop()
      logger.info("Shutdown complete.")
    }

    // ── Block until the query stops ────────────────────────────────────────
    try {
      streamingQuery.awaitTermination()
    } catch {
      case ex: Exception =>
        logger.error(s"Streaming query failed: ${ex.getMessage}", ex)
        throw ex
    }
  }
}
