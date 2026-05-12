package com.aqe.config

import com.typesafe.config.{Config, ConfigFactory}

/**
 * All runtime knobs for the demo job.
 * Loaded from application.conf; overridable via env vars.
 */
final case class AppConfig(
  // Spark UI
  sparkUiPort: Int,
  checkpointLocation: String,

  // Streaming
  rowsPerSecond: Int,
  triggerInterval: String,

  // Prometheus
  metricsPort: Int,

  // AQE tuning
  shufflePartitions: Int,
  advisoryPartitionSize: String,
  autoBroadcastThreshold: String,
  skewFactor: Int,
  skewThreshold: String,
)

object AppConfig {

  def load(): AppConfig = fromConfig(ConfigFactory.load())

  def fromConfig(c: Config): AppConfig = {
    val s  = c.getConfig("aqe-demo.spark")
    val st = c.getConfig("aqe-demo.streaming")
    val m  = c.getConfig("aqe-demo.metrics")
    val a  = c.getConfig("aqe-demo.aqe")

    AppConfig(
      sparkUiPort            = s.getInt("ui-port"),
      checkpointLocation     = s.getString("checkpoint-location"),
      rowsPerSecond          = st.getInt("rows-per-second"),
      triggerInterval        = st.getString("trigger-interval"),
      metricsPort            = m.getInt("port"),
      shufflePartitions      = a.getInt("shuffle-partitions"),
      advisoryPartitionSize  = a.getString("advisory-partition-size"),
      autoBroadcastThreshold = a.getString("auto-broadcast-threshold"),
      skewFactor             = a.getInt("skew-factor"),
      skewThreshold          = a.getString("skew-threshold"),
    )
  }
}
