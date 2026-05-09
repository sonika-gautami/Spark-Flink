package com.pipeline.job

import com.pipeline.aggregate.WindowAggregator
import com.pipeline.config.PipelineConfig
import com.pipeline.enrichment.EnrichmentJoin
import com.pipeline.filter.RecordFilter
import com.pipeline.flatten.ArrayFlattener
import com.pipeline.metrics.{MetricsServer, StreamingMetricsListener}
import com.pipeline.sinks.Sinks
import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.streaming.StreamingQuery


/**
 * StreamingPipeline — production entrypoint.
 *
 * Wires all pipeline stages together and manages the lifecycle of
 * two independent StreamingQuery instances (Kafka + ClickHouse sinks).
 *
 * ── Two-query design ─────────────────────────────────────────────────────
 * We start two separate writeStream queries on the SAME aggregated DataFrame.
 * Spark evaluates the aggregation independently for each query — this means
 * the aggregation runs twice, but the alternative (a single query writing to
 * two sinks via foreachBatch) has a worse failure mode: a ClickHouse timeout
 * blocks the Kafka write in the same batch, causing Kafka lag.
 *
 * If the CPU cost of double-aggregation is unacceptable, cache the aggregated
 * DataFrame and use foreachBatch with a branch — but then you lose independent
 * checkpointing (one batch failure stops both sinks).
 *
 * ── Restart behaviour ────────────────────────────────────────────────────
 * - Spark reads committed Kafka offsets from the checkpoint WAL on S3.
 * - The streaming state store (RocksDB, also on S3) is restored.
 * - Kafka offsets not yet committed → Spark re-reads those records.
 * - ClickHouse: ReplacingMergeTree deduplicates re-sent rows on merge.
 * - Net result: at-least-once delivery with application-level deduplication.
 *
 * ── Graceful shutdown ────────────────────────────────────────────────────
 * - JVM shutdown hook stops all active queries cleanly.
 * - spark.streaming.stopGracefullyOnShutdown=true (set in SparkSessionBuilder)
 *      flushes the in-flight microbatch before stopping.
 * - Kubernetes: send SIGTERM, wait for terminationGracePeriodSeconds (set to 120s).
 */
object StreamingPipeline extends LazyLogging {

  def main(args: Array[String]): Unit = {
    val cfg = PipelineConfig.load()
    val spark = SparkSessionBuilder.build(cfg)
    spark.sparkContext.setLogLevel("WARN")

    logger.info("=" * 60)
    logger.info("Starting EventStreamingPipeline")
    logger.info(s"  Kafka source:  ${cfg.sourceTopic} @ ${cfg.kafkaBrokers}")
    logger.info(s"  Kafka sink:    ${cfg.sinkTopicKafka}")
    logger.info(s"  ClickHouse:    ${cfg.clickhouseTable} @ ${cfg.clickhouseJdbcUrl}")
    logger.info(s"  Checkpoint:    ${cfg.checkpointBase}")
    logger.info(s"  Window:        ${cfg.windowDuration} / watermark ${cfg.watermarkDelay}")
    logger.info(s"  Trigger:       ${cfg.triggerInterval}")
    logger.info("=" * 60)

    // ── Prometheus metrics server ──────────────────────────
    val metricsServer = MetricsServer.start(cfg.metricsPort)

    // ── Register streaming listener BEFORE starting queries ──
    val listener = new StreamingMetricsListener()
    spark.streams.addListener(listener)

    // ── Load enrichment metadata ───────────────────────────
    val (userMeta, eventMeta) = EnrichmentJoin.loadMetadataTables(spark, cfg)

    // ── Build the pipeline DAG ─────────────────────────────
    // None of these trigger computation — they build a logical plan.
    val rawDf = KafkaSource.read(spark, cfg)
    val parsedDf = KafkaSource.parse(rawDf)
    val filteredDf = RecordFilter(parsedDf)
    val enrichedDf = EnrichmentJoin(filteredDf, userMeta, eventMeta)
    val flattenedDf = ArrayFlattener(enrichedDf)
    val aggDf = WindowAggregator(flattenedDf, cfg)

    // ── Start sinks (two independent streaming queries) ────
    val kafkaQuery: StreamingQuery = Sinks.writeToKafka(aggDf, cfg)
    val chQuery: StreamingQuery = Sinks.writeToClickHouse(aggDf, cfg)

    logger.info(s"Kafka sink query started:      id=${kafkaQuery.id}  name=${kafkaQuery.name}")
    logger.info(s"ClickHouse sink query started: id=${chQuery.id}  name=${chQuery.name}")

    // ── Register shutdown hook for graceful stop ───────────
    sys.addShutdownHook {
      logger.info("Shutdown signal received — stopping streaming queries gracefully...")
      spark.streams.active.foreach { q =>
        logger.info(s"Stopping query: ${q.name}")
        q.stop()
      }
      metricsServer.close()
      spark.stop()
      logger.info("Pipeline shut down cleanly.")
    }

    // ── Block until any query terminates ──────────────────
    // awaitAnyTermination() returns when the first query stops
    // (either cleanly or due to error).
    try {
      spark.streams.awaitAnyTermination()
    } catch {
      case ex: Exception =>
        logger.error(s"A streaming query failed: ${ex.getMessage}", ex)
        // In production: trigger PagerDuty alert here before re-throwing.
        // The k8s operator will restart the pod; checkpoint ensures no data loss.
        throw ex
    } finally {
      logger.warn("awaitAnyTermination returned — checking query status:")
      spark.streams.active.foreach { q =>
        logger.warn(s"  Still active: ${q.name}")
      }
    }
  }
}
