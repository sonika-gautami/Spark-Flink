package com.pipeline.metrics

import com.typesafe.scalalogging.LazyLogging
import io.prometheus.client.exporter.HTTPServer
import io.prometheus.client.hotspot.DefaultExports
import io.prometheus.client.{Counter, Gauge}
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.streaming.StreamingQueryListener.{QueryProgressEvent, QueryStartedEvent, QueryTerminatedEvent}

import java.time.Instant
import scala.util.Try

/**
 * StreamingMetricsListener — bridges Spark's streaming progress events
 * to Prometheus metrics, scraped by Grafana every 15 seconds.
 *
 * Registered via spark.streams.addListener(new StreamingMetricsListener())
 * BEFORE starting any streaming queries — otherwise early batches are missed.
 *
 * ── Key metrics and what they tell you ──────────────────────────────────
 *
 * spark_input_rows_per_sec   → throughput gauge. Alert if drops below 10k/s
 * (Kafka issue, consumer lag, or job crashed).
 *
 * spark_batch_duration_ms    → processing time per microbatch. Should be
 * comfortably below trigger interval (500ms).
 * Sustained spikes mean executor pressure:
 * check GC, ClickHouse write latency, skew.
 *
 * spark_watermark_lag_sec    → how far behind the watermark is from the
 * latest event time. Growing lag = late record
 * storm. Alert at 600s (10 min = our tolerance).
 *
 * spark_state_rows_total     → rows in RocksDB state store. Should plateau.
 * Unbounded growth = watermark not advancing
 * (likely bug: event_time is null or constant).
 *
 * spark_batches_total        → monotonically increasing counter. Rate of
 * increase should equal 1/trigger_interval.
 *
 * spark_batch_errors_total   → count of queries that terminated with error.
 * Non-zero = page on-call.
 */
class StreamingMetricsListener extends StreamingQueryListener with LazyLogging {

  // ── Prometheus metric definitions ──────────────────────────
  // Label: "query" — one set of metrics per named streaming query.

  private val inputRate = Gauge.build()
    .name("spark_input_rows_per_sec")
    .help("Input rows per second for each streaming query")
    .labelNames("query")
    .register()

  private val processRate = Gauge.build()
    .name("spark_process_rows_per_sec")
    .help("Processed rows per second for each streaming query")
    .labelNames("query")
    .register()

  private val batchDuration = Gauge.build()
    .name("spark_batch_duration_ms")
    .help("Microbatch processing duration in milliseconds")
    .labelNames("query")
    .register()

  private val watermarkLag = Gauge.build()
    .name("spark_watermark_lag_sec")
    .help("Seconds between max event_time seen and current watermark")
    .labelNames("query")
    .register()

  private val stateRows = Gauge.build()
    .name("spark_state_rows_total")
    .help("Total rows held in the streaming state store (RocksDB)")
    .labelNames("query")
    .register()

  private val batchesTotal = Counter.build()
    .name("spark_batches_total")
    .help("Total number of microbatches processed")
    .labelNames("query")
    .register()

  private val errorsTotal = Counter.build()
    .name("spark_batch_errors_total")
    .help("Total number of streaming query errors / terminations")
    .labelNames("query")
    .register()

  // ── Listener callbacks ──────────────────────────────────────

  override def onQueryStarted(event: QueryStartedEvent): Unit =
    logger.info(s"Streaming query started: name=${event.name} id=${event.id} runId=${event.runId}")

  override def onQueryProgress(event: QueryProgressEvent): Unit = {
    val p = event.progress
    val query = Option(p.name).getOrElse(p.id.toString)

    // ── Throughput ───────────────────────────────────────────
    inputRate.labels(query).set(p.inputRowsPerSecond)
    processRate.labels(query).set(p.processedRowsPerSecond)
    batchDuration.labels(query).set(p.batchDuration)
    batchesTotal.labels(query).inc()

    // ── Watermark lag ─────────────────────────────────────────
    // p.eventTime is a Java Map[String, String] with keys "max" and "watermark"
    // Both are ISO-8601 strings. We compute lag in seconds.
    Try {
      val et = p.eventTime
      if (et != null && et.containsKey("max") && et.containsKey("watermark")) {
        val maxEvt = Instant.parse(et.get("max")).getEpochSecond
        val wm = Instant.parse(et.get("watermark")).getEpochSecond
        watermarkLag.labels(query).set((maxEvt - wm).toDouble)
      }
    }.failed.foreach { ex =>
      logger.warn(s"Failed to parse watermark event times for query $query: ${ex.getMessage}")
    }

    // ── State store size ──────────────────────────────────────
    Option(p.stateOperators).foreach { ops =>
      val totalStateRows = ops.map(_.numRowsTotal).sum
      stateRows.labels(query).set(totalStateRows.toDouble)
    }

    // ── Structured log — every batch ─────────────────────────
    // Parsed by Kibana / Loki for alerting and debugging.
    logger.info(
      s"""[batch] query=$query batchId=${p.batchId} """ +
        s"""inputRate=${p.inputRowsPerSecond.toLong}/s """ +
        s"""processRate=${p.processedRowsPerSecond.toLong}/s """ +
        s"""batchMs=${p.batchDuration} """ +
        s"""numInputRows=${p.numInputRows}"""
    )
  }

  override def onQueryTerminated(event: QueryTerminatedEvent): Unit = {
    event.exception match {
      case Some(ex) =>
        logger.error(s"Streaming query TERMINATED with error: id=${event.id} error=$ex")
        errorsTotal.labels(event.id.toString).inc()
      // In production: trigger PagerDuty / OpsGenie alert here.
      // e.g. PagerDutyClient.triggerCritical(s"Spark query ${event.id} crashed: $ex")
      case None =>
        logger.info(s"Streaming query terminated cleanly: id=${event.id}")
    }
  }
}

object MetricsServer extends LazyLogging {

  /**
   * Start the Prometheus HTTP server on the configured port.
   * Grafana scrapes http://<driver>:<port>/metrics every 15s.
   * JVM metrics (GC, heap, threads) are registered automatically via DefaultExports.
   */
  def start(port: Int): HTTPServer = {
    DefaultExports.initialize() // JVM metrics: jvm_gc_*, jvm_memory_*, jvm_threads_*
    val server = new HTTPServer(port)
    logger.info(s"Prometheus metrics server started on port $port")
    server
  }
}
