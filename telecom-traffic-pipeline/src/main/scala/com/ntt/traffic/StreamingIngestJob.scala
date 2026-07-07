package com.ntt.traffic

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

/**
 * THIN streaming ingest: lands raw Kafka -> bronze Hive tables. NO joins / NO
 * enrichment here (that is the batch job's responsibility). This keeps the
 * latency-critical path free of shuffle and bounds peak load with maxOffsetsPerTrigger.
 *
 * Run one instance per topic (flow / radius), or generalise via args.
 *
 *   StreamingIngestJob <topic> <bronzeTable> <flow|radius> <checkpointPath> <bootstrap>
 */
object StreamingIngestJob {

  def main(args: Array[String]): Unit = {
    require(args.length >= 5, "usage: <topic> <bronzeTable> <flow|radius> <checkpoint> <bootstrap>")
    val Array(topic, table, kind, checkpoint, bootstrap) = args.take(5)

    val spark = SparkSession.builder()
      .appName(s"ingest-$topic")
      .enableHiveSupport()
      .getOrCreate()

    val schema = kind match {
      case "flow"   => Schemas.FlowSchema
      case "radius" => Schemas.RadiusSchema
      case other    => sys.error(s"unknown kind: $other")
    }

    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrap)
      .option("subscribe", topic)
      .option("startingOffsets", "latest")
      .option("maxOffsetsPerTrigger", 5000000) // cap batch size against the 60 GiB/hr peak
      .load()

    // value is JSON (adjust if Avro/Protobuf); parse to the typed schema
    val tsCol = if (kind == "flow") "flow_ts" else "event_ts"
    val parsed = raw
      .selectExpr("CAST(value AS STRING) AS json")
      .select(from_json(col("json"), schema).as("r")).select("r.*")
      .withColumn("dt",   to_date(col(tsCol)))
      .withColumn("hour", hour(col(tsCol)))

    val query = parsed.writeStream
      .format("orc")
      .option("compression", "snappy") // fast for streaming micro-writes; batch rewrites to zstd
      // cap rows/file so each micro-batch doesn't spray tiny files; compaction merges later
      .option("maxRecordsPerFile", 2000000)
      .option("checkpointLocation", checkpoint)
      .partitionBy("dt", "hour")
      .outputMode("append")
      .trigger(Trigger.ProcessingTime("60 seconds"))
      .toTable(table)

    query.awaitTermination()
  }
}
