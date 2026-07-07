package com.pipeline.sinks

import com.pipeline.config.PipelineConfig
import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery, Trigger}
import org.apache.spark.sql.{DataFrame, functions => F}
import org.apache.spark.storage.StorageLevel

/**
 * Sinks — write aggregated results to Kafka and ClickHouse.
 *
 * Two separate StreamingQuery instances so a ClickHouse slowdown
 * does not block Kafka writes (and vice versa). Each has its own
 * checkpoint directory and trigger.
 */
object Sinks extends LazyLogging {

  // ─────────────────────────────────────────────────────────────────
  // Kafka sink
  // ─────────────────────────────────────────────────────────────────

  /**
   * Write aggregated rows to the downstream Kafka topic.
   *
   * Key = user_id  → guarantees per-user ordering for consumers.
   * Value = full row as JSON.
   *
   * Delivery guarantees:
   *   - acks=all + enable.idempotence=true + retries=5 → effectively exactly-once
   *     from Spark's perspective (Kafka deduplicates on sequence numbers).
   *   - Spark checkpoint ensures offset commit happens AFTER Kafka ack.
   */
  def writeToKafka(df: DataFrame, cfg: PipelineConfig): StreamingQuery = {
    val kafkaDf = df.select(
      F.col("user_id").cast("string").cast("binary").alias("key"),
      F.to_json(F.struct(df.columns.map(F.col): _*)).cast("string").cast("binary").alias("value"),
    )

    kafkaDf.writeStream
      .format("kafka")
      .option("kafka.bootstrap.servers", cfg.kafkaBrokers)
      .option("topic", cfg.sinkTopicKafka)
      .option("kafka.security.protocol", cfg.kafkaSecurityProtocol)
      .option("kafka.sasl.mechanism", cfg.kafkaSaslMechanism)
      .option("kafka.sasl.jaas.config", cfg.kafkaJaasConfig)

      // ── Delivery guarantees ──────────────────────────────
      // The producer considers a write successful only when the leader and all in-sync replicas (ISR) have acknowledged the record.
      // This gives the strongest durability among acks=0/1/all;
      // Ideally 1 should be enough
      .option("kafka.acks", "all")
      // no of times, it should try to resend messages in case of any failure
      .option("kafka.retries", "5")
      // if set to true, when retries > 0 then, this prevents duplicate with retires.
      // if set to true, max.in.flight.requests.per.connection must be set to <= 5.
      .option("kafka.enable.idempotence", "true")
      .option("kafka.max.in.flight.requests.per.connection", "1")
      // Prefer compression for network efficiency at high throughput.
      .option("kafka.compression.type", "snappy")
      // ── Reliability ───────────────────────────────────────
      .option("checkpointLocation", s"${cfg.checkpointBase}/kafka-sink")
      .outputMode("append")
      .trigger(Trigger.ProcessingTime(cfg.triggerInterval.toMillis.toString + " milliseconds"))
      .queryName("kafka-sink-query")
      .start()
  }

  // ─────────────────────────────────────────────────────────────────
  // ClickHouse sink — foreachBatch pattern
  // ─────────────────────────────────────────────────────────────────

  /**
   * Write aggregated rows to ClickHouse via foreachBatch + JDBC bulk insert.
   *
   * Why foreachBatch instead of .format("jdbc") directly?
   *
   * The built-in JDBC sink issues one INSERT per row. At our throughput that
   * means potentially millions of single-row INSERTs per second — ClickHouse
   * handles bulk inserts of tens-of-thousands of rows per statement very
   * efficiently, but single-row inserts saturate its merge tree with tiny parts
   * and cause severe write amplification.
   *
   * foreachBatch gives us a static DataFrame per microbatch, so we can:
   *   1. Repartition to control JDBC connection parallelism
   *      2. Use batchsize=50000 → large INSERT statements
   *      3. Implement idempotency via ClickHouse ReplacingMergeTree
   *
   * Idempotency / restart safety:
   * ClickHouse ReplacingMergeTree(written_at) deduplicates rows with the
   * same ORDER BY key (window_start, user_id, event_type, region) on merge,
   * keeping the row with the latest written_at. So if Spark re-processes a
   * microbatch after a restart, duplicate rows are written but eventually
   * collapsed by ClickHouse's background merge. For queries that need
   * immediate consistency, use FINAL keyword in SELECT or query
   * after OPTIMIZE TABLE (for low-traffic periods).
   */
  def writeToClickHouse(df: DataFrame, cfg: PipelineConfig): StreamingQuery = {

    def writeBatch(batchDf: DataFrame, batchId: Long): Unit = {
      // Persist so we don't re-compute the batch multiple times (count + JDBC write).
      val cached = batchDf.persist(StorageLevel.MEMORY_AND_DISK)
      try {
        if (cached.isEmpty) {
          logger.info(s"[ClickHouse] Batch $batchId is empty — skipping write")
          return
        }

        val rowCount = cached.count()
        logger.info(s"[ClickHouse] Batch $batchId: writing $rowCount rows")

        cached
          // Repartition to match JDBC connection count — each partition → one connection.
          // Keep low (4–8) to avoid connection pool exhaustion on ClickHouse side.
          .repartition(cfg.clickhouseParallelism)
          .write
          .format("jdbc")
          .option("url", cfg.clickhouseJdbcUrl)
          .option("dbtable", cfg.clickhouseTable)
          .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
          .option("user", cfg.clickhouseUser)
          .option("password", cfg.clickhousePassword)
          .option("batchsize", cfg.clickhouseBatchSize.toString)
          .option("numPartitions", cfg.clickhouseParallelism.toString)
          // ReplacingMergeTree handles dedup — safe to always append
          .mode("append")
          .save()

        logger.info(s"[ClickHouse] Batch $batchId: write complete ($rowCount rows)")
      } catch {
        case ex: Exception =>
          // Let Spark retry the batch (controlled by spark.task.maxFailures).
          // Because ClickHouse uses ReplacingMergeTree, re-sending the same
          // rows is safe — they will be deduplicated on the next merge.
          logger.error(s"[ClickHouse] Batch $batchId write failed: ${ex.getMessage}", ex)
          throw ex
      } finally {
        cached.unpersist(blocking = false)
      }
    }

    df.writeStream
      .foreachBatch(writeBatch _)
      .option("checkpointLocation", s"${cfg.checkpointBase}/clickhouse-sink")
      .outputMode("append")
      .outputMode(OutputMode.Update())
      .trigger(Trigger.ProcessingTime(cfg.triggerInterval.toMillis.toString + " milliseconds"))
      .queryName("clickhouse-sink-query")
      .start()
  }
}
