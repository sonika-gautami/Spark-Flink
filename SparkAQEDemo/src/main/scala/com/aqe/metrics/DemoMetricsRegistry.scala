package com.aqe.metrics

import com.typesafe.scalalogging.LazyLogging
import io.prometheus.client.exporter.HTTPServer
import io.prometheus.client.hotspot.DefaultExports
import io.prometheus.client.{Counter, Gauge}

/**
 * DemoMetricsRegistry — singleton Prometheus metric definitions.
 *
 * All metrics are registered once at JVM startup. The HTTPServer exposes them
 * at http://localhost:<port>/metrics in the Prometheus text format.
 *
 * ── Metrics exposed ───────────────────────────────────────────────────────────
 *
 * aqe_demo_batches_total            Counter  — total micro-batches processed
 * aqe_demo_batch_duration_ms        Gauge    — wall-clock ms for the last batch
 *
 * aqe_broadcast_join_result_rows    Gauge    — rows from the broadcast-join demo
 * aqe_coalesce_before_partitions    Gauge    — shuffle partitions before coalescing
 * aqe_coalesce_after_partitions     Gauge    — shuffle partitions after AQE coalesces
 * aqe_skew_join_total_rows          Gauge    — total rows from the skew-join demo
 * aqe_skew_join_hot_key_rows        Gauge    — rows in the hot (skewed) partition
 *
 * spark_streaming_input_rows        Gauge{query}  — input rows for the streaming query
 * spark_streaming_batch_duration_ms Gauge{query}  — streaming microbatch duration
 * spark_streaming_batches_total     Counter{query} — streaming microbatch count
 * spark_streaming_errors_total      Counter{query} — streaming query errors
 *
 * jvm_*  (GC, heap, threads) via DefaultExports
 */
object DemoMetricsRegistry extends LazyLogging {

  // ── AQE demo metrics ────────────────────────────────────────────────────────

  val batchesTotal: Counter = Counter.build()
    .name("aqe_demo_batches_total")
    .help("Total number of AQE demo micro-batches completed")
    .register()

  val batchDurationMs: Gauge = Gauge.build()
    .name("aqe_demo_batch_duration_ms")
    .help("Wall-clock milliseconds taken by the last AQE demo batch (all three demos)")
    .register()

  val broadcastJoinRows: Gauge = Gauge.build()
    .name("aqe_broadcast_join_result_rows")
    .help("Number of rows returned by the BroadcastJoin demo (should equal CategoryCount)")
    .register()

  val coalesceBeforePartitions: Gauge = Gauge.build()
    .name("aqe_coalesce_before_partitions")
    .help("Shuffle partition count before AQE coalescing (= spark.sql.shuffle.partitions)")
    .register()

  val coalesceAfterPartitions: Gauge = Gauge.build()
    .name("aqe_coalesce_after_partitions")
    .help("Actual output partition count after AQE coalescing — should be << before value")
    .register()

  val skewJoinTotalRows: Gauge = Gauge.build()
    .name("aqe_skew_join_total_rows")
    .help("Total rows produced by the SkewJoin demo after join + aggregation")
    .register()

  val skewJoinHotKeyRows: Gauge = Gauge.build()
    .name("aqe_skew_join_hot_key_rows")
    .help("Rows in the hot (skewed) partition (join_key=0) — ~90% of skewJoinTotalRows")
    .register()

  // ── Streaming metrics (populated by AQEStreamingListener) ──────────────────

  val streamingInputRows: Gauge = Gauge.build()
    .name("spark_streaming_input_rows")
    .help("Input rows per micro-batch for each streaming query")
    .labelNames("query")
    .register()

  val streamingBatchDurationMs: Gauge = Gauge.build()
    .name("spark_streaming_batch_duration_ms")
    .help("Micro-batch processing duration in milliseconds")
    .labelNames("query")
    .register()

  val streamingBatchesTotal: Counter = Counter.build()
    .name("spark_streaming_batches_total")
    .help("Total micro-batches processed by each streaming query")
    .labelNames("query")
    .register()

  val streamingErrorsTotal: Counter = Counter.build()
    .name("spark_streaming_errors_total")
    .help("Total streaming query errors / abnormal terminations")
    .labelNames("query")
    .register()

  // ── HTTP server ─────────────────────────────────────────────────────────────

  def startServer(preferredPort: Int): (HTTPServer, Int) = {
    DefaultExports.initialize()  // registers jvm_gc_*, jvm_memory_*, jvm_threads_*
    // Try preferred port, then increment until a free one is found.
    val (server, boundPort) = Iterator.from(preferredPort)
      .map { p =>
        try Some(new HTTPServer(p) -> p)
        catch { case _: java.net.BindException => None }
      }
      .collectFirst { case Some(x) => x }
      .get
    logger.info(s"Prometheus metrics server started — http://localhost:$boundPort/metrics")
    (server, boundPort)
  }
}
