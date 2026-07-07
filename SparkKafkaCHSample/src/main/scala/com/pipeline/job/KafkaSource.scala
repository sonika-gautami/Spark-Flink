package com.pipeline.job

import com.pipeline.config.{PipelineConfig, Schemas}
import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.{DataFrame, SparkSession, functions => F}

/**
 * KafkaSource — reads raw events from Kafka and deserialises the JSON payload.
 *
 * Two-step design:
 *   1. readStream → raw Kafka DataFrame (value = bytes)
 *      2. parse()    → typed DataFrame with all event fields as columns
 *
 * Keeping them separate means tests can inject any DataFrame as "raw Kafka"
 * without standing up a Kafka cluster.
 *
 * ── maxOffsetsPerTrigger (backpressure) ──────────────────────────────────
 * Without this, Spark reads ALL available records in each microbatch.
 * During a Kafka lag spike (e.g. after a restart), this means one
 * enormous batch that takes minutes and causes OOM.
 *
 * With maxOffsetsPerTrigger = 120_000:
 *   - At 200k/sec → each batch processes ~600ms of data
 *   - Trigger interval is 500ms → tight but comfortable headroom
 *   - Lag recovers gradually: each batch catches up 120k records
 *     while consuming the live 100k (net catch-up = 20k/batch)
 *   - Tune upward if catch-up is too slow, downward if batches take > 1s
 *
 * ── failOnDataLoss = false ────────────────────────────────────────────────
 * If Kafka retention deletes records that Spark hasn't consumed yet,
 * the default behaviour is to throw an exception. At 200k/sec with tight
 * retention, a restart pause can cause data loss — we accept it and log
 * rather than crashing the job. If you need zero data loss, increase
 * Kafka retention to at least 2× your worst-case restart time.
 */
object KafkaSource extends LazyLogging {

  /**
   * Create the raw Kafka readStream.
   * Returns a DataFrame with columns: key, value, topic, partition, offset, timestamp, ...
   */
  def read(spark: SparkSession, cfg: PipelineConfig): DataFrame = {
    logger.info(
      s"Opening Kafka source: brokers=${cfg.kafkaBrokers} " +
        s"topic=${cfg.sourceTopic} " +
        s"maxOffsetsPerTrigger=${cfg.maxOffsetsPerTrigger}"
    )

    spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", cfg.kafkaBrokers)
      .option("subscribe", cfg.sourceTopic)
      .option("startingOffsets", "latest") // first run: start from now
      // limit the per-batch processing to avoid spikes/prevent OOM in case of sudden increase in data-rate OR after shutdown, there is heavy kafka lag.
      .option("maxOffsetsPerTrigger", cfg.maxOffsetsPerTrigger)
      // in case job was down for 4 hours and retention in kafka was 2 hours; the checkpoint-kafka-offset won't exist in kafka anymore
      //  => in such case false means continue from available offset and ignore missing offset/data-loss.
      .option("failOnDataLoss", "false") // handle Kafka retention gaps
      .option("kafka.security.protocol", cfg.kafkaSecurityProtocol)
      .option("kafka.sasl.mechanism", cfg.kafkaSaslMechanism)
      .option("kafka.sasl.jaas.config", cfg.kafkaJaasConfig)
      .option("kafka.group.id", cfg.consumerGroupId)
      // ── Fetch tuning ──────────────────────────────────────
      // 50 MB total fetch per broker round-trip
      .option("kafka.fetch.max.bytes", cfg.kafkaFetchMaxBytes.toString)
      // 4 MB per partition per fetch (50MB / 12 partitions = ~4MB headroom each)
      .option("kafka.max.partition.fetch.bytes", "4194304")
      // Don't wait long for a full fetch — we prefer low latency over large batches
      // => either wait of 1 byte of data to fetch Or 200 ms to fetch
      .option("kafka.fetch.min.bytes", "1")
      .option("kafka.fetch.max.wait.ms", "200")
      .load()
  }

  /**
   * Parse the raw Kafka bytes into a typed event DataFrame.
   *
   * Malformed JSON → from_json returns null for all fields.
   * The filter stage (Stage 1) then drops those rows.
   * This is intentional: we never throw in the parser, because a single
   * corrupt message should not crash the entire microbatch.
   */
  def parse(rawDf: DataFrame): DataFrame = {

    rawDf.select(
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ingest_time"), // broker-assigned timestamp
        // Deserialise JSON value — corrupt records produce null struct
        F.from_json(
          F.col("value").cast("string"),
          Schemas.rawEventSchema,
        ).alias("data"),
      )
      // Promote all fields from the nested data struct to top-level columns
      .select(
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("kafka_ingest_time"),
        F.col("data.*"),
      )
  }
}
