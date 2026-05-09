package com.pipeline.flink.config;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;

public final class PipelineConfig {
  public final Kafka kafka;
  public final ClickHouse clickhouse;
  public final Streaming streaming;

  private PipelineConfig(Kafka kafka, ClickHouse clickhouse, Streaming streaming) {
    this.kafka = kafka;
    this.clickhouse = clickhouse;
    this.streaming = streaming;
  }

  public static PipelineConfig load() {
    Config cfg = ConfigFactory.load().getConfig("pipeline");
    return new PipelineConfig(
        Kafka.from(cfg.getConfig("kafka")),
        ClickHouse.from(cfg.getConfig("clickhouse")),
        Streaming.from(cfg.getConfig("streaming"))
    );
  }

  public static final class Kafka {
    public final String brokers;
    public final String sourceTopic;
    public final String sinkTopic;
    public final String consumerGroupId;
    public final String securityProtocol;
    public final String saslMechanism;
    public final String jaasConfig;
    public final String transactionalIdPrefix;
    public final String dlqTopic;

    private Kafka(
        String brokers,
        String sourceTopic,
        String sinkTopic,
        String consumerGroupId,
        String securityProtocol,
        String saslMechanism,
        String jaasConfig,
        String transactionalIdPrefix,
        String dlqTopic
    ) {
      this.brokers = brokers;
      this.sourceTopic = sourceTopic;
      this.sinkTopic = sinkTopic;
      this.consumerGroupId = consumerGroupId;
      this.securityProtocol = securityProtocol;
      this.saslMechanism = saslMechanism;
      this.jaasConfig = jaasConfig;
      this.transactionalIdPrefix = transactionalIdPrefix;
      this.dlqTopic = dlqTopic;
    }

    static Kafka from(Config c) {
      return new Kafka(
          c.getString("brokers"),
          c.getString("source-topic"),
          c.getString("sink-topic"),
          c.getString("consumer-group-id"),
          c.getString("security-protocol"),
          c.getString("sasl-mechanism"),
          c.getString("jaas-config"),
          c.getString("transactional-id-prefix"),
          c.getString("dlq-topic")
      );
    }
  }

  public static final class ClickHouse {
    public final String jdbcUrl;
    public final String table;
    public final String user;
    public final String password;
    public final int batchSize;
    public final int maxRetries;

    private ClickHouse(String jdbcUrl, String table, String user, String password, int batchSize, int maxRetries) {
      this.jdbcUrl = jdbcUrl;
      this.table = table;
      this.user = user;
      this.password = password;
      this.batchSize = batchSize;
      this.maxRetries = maxRetries;
    }

    static ClickHouse from(Config c) {
      return new ClickHouse(
          c.getString("jdbc-url"),
          c.getString("table"),
          c.getString("user"),
          c.getString("password"),
          c.getInt("batch-size"),
          c.getInt("max-retries")
      );
    }
  }

  public static final class Streaming {
    public final long checkpointIntervalMs;
    public final String checkpointStorage;
    public final int restartAttempts;
    public final long restartDelayMs;
    public final int windowDurationMinutes;
    public final int watermarkDelayMinutes;

    private Streaming(
        long checkpointIntervalMs,
        String checkpointStorage,
        int restartAttempts,
        long restartDelayMs,
        int windowDurationMinutes,
        int watermarkDelayMinutes
    ) {
      this.checkpointIntervalMs = checkpointIntervalMs;
      this.checkpointStorage = checkpointStorage;
      this.restartAttempts = restartAttempts;
      this.restartDelayMs = restartDelayMs;
      this.windowDurationMinutes = windowDurationMinutes;
      this.watermarkDelayMinutes = watermarkDelayMinutes;
    }

    static Streaming from(Config c) {
      return new Streaming(
          c.getLong("checkpoint-interval-ms"),
          c.getString("checkpoint-storage"),
          c.getInt("restart-attempts"),
          c.getLong("restart-delay-ms"),
          c.getInt("window-duration-minutes"),
          c.getInt("watermark-delay-minutes")
      );
    }
  }
}

