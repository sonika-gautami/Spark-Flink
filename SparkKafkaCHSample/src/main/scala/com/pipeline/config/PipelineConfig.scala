package com.pipeline.config

import com.typesafe.config.{Config, ConfigFactory}

import scala.concurrent.duration.{Duration, DurationLong}

/**
 * PipelineConfig — all knobs for the streaming job.
 *
 * Loaded from application.conf (which reads env vars via ${?ENV_VAR} syntax).
 * Every field has a sensible default so local dev works out of the box.
 *
 * Design principle: no magic strings anywhere in the codebase —
 * everything flows through here, making tuning and scaling
 * a config change, not a code change.
 */
final case class PipelineConfig(
  // ── Kafka source ──────────────────────────────────────────
  kafkaBrokers:          String,
  sourceTopic:           String,
  consumerGroupId:       String,
  maxOffsetsPerTrigger:  Long,    // backpressure: cap microbatch size
  kafkaSaslMechanism:    String,
  kafkaSecurityProtocol: String,
  kafkaJaasConfig:       String,
  kafkaFetchMaxBytes:    Long,
  kafkaPartitions:       Int,     // used to set shuffle.partitions

  // ── Kafka sink ────────────────────────────────────────────
  sinkTopicKafka:        String,

  // ── ClickHouse sink ───────────────────────────────────────
  clickhouseJdbcUrl:     String,
  clickhouseTable:       String,
  clickhouseUser:        String,
  clickhousePassword:    String,
  clickhouseBatchSize:   Int,
  clickhouseParallelism: Int,     // number of JDBC connections per batch

  // ── Streaming behaviour ───────────────────────────────────
  triggerInterval:       Duration,
  checkpointBase:        String,
  windowDuration:        String,  // e.g. "5 minutes"
  watermarkDelay:        String,  // e.g. "10 minutes"

  // ── Enrichment sources ────────────────────────────────────
  userMetaPath:          String,
  eventMetaPath:         String,

  // ── Prometheus ────────────────────────────────────────────
  metricsPort:           Int,
)

object PipelineConfig {

  /**
   * Load from the resolved Typesafe Config.
   * application.conf uses ${?ENV_VAR} substitution so prod values
   * come from k8s Secrets without changing code.
   */
  def load(): PipelineConfig = fromConfig(ConfigFactory.load())

  def fromConfig(c: Config): PipelineConfig = {
    val k = c.getConfig("pipeline.kafka")
    val ch = c.getConfig("pipeline.clickhouse")
    val s = c.getConfig("pipeline.streaming")
    val e = c.getConfig("pipeline.enrichment")
    val m = c.getConfig("pipeline.metrics")

    PipelineConfig(
      kafkaBrokers          = k.getString("brokers"),
      sourceTopic           = k.getString("source-topic"),
      consumerGroupId       = k.getString("consumer-group-id"),
      maxOffsetsPerTrigger  = k.getLong("max-offsets-per-trigger"),
      kafkaSaslMechanism    = k.getString("sasl-mechanism"),
      kafkaSecurityProtocol = k.getString("security-protocol"),
      kafkaJaasConfig       = k.getString("jaas-config"),
      kafkaFetchMaxBytes    = k.getLong("fetch-max-bytes"),
      kafkaPartitions       = k.getInt("partitions"),
      sinkTopicKafka        = k.getString("sink-topic"),

      clickhouseJdbcUrl     = ch.getString("jdbc-url"),
      clickhouseTable       = ch.getString("table"),
      clickhouseUser        = ch.getString("user"),
      clickhousePassword    = ch.getString("password"),
      clickhouseBatchSize   = ch.getInt("batch-size"),
      clickhouseParallelism = ch.getInt("parallelism"),

      triggerInterval       = s.getDuration("trigger-interval").toMillis.millis,
      checkpointBase        = s.getString("checkpoint-base"),
      windowDuration        = s.getString("window-duration"),
      watermarkDelay        = s.getString("watermark-delay"),

      userMetaPath          = e.getString("user-meta-path"),
      eventMetaPath         = e.getString("event-meta-path"),

      metricsPort           = m.getInt("port"),
    )
  }
}
