package com.pipeline.job

import com.pipeline.config.PipelineConfig
import org.apache.spark.sql.SparkSession

/**
 * SparkSessionBuilder — centralises all Spark configuration knobs.
 *
 * Configuration philosophy:
 *   - Correctness first (serialiser, state store, task retries)
 *   - Memory next (off-heap for RocksDB, executor overhead)
 *   - Performance last (AQE, shuffle partitions, broadcast threshold)
 *
 * All values can be overridden via spark-submit --conf without
 * changing this file — these are defaults, not hard-coded mandates.
 */
object SparkSessionBuilder {

  def build(cfg: PipelineConfig, appName: String = "EventStreamingPipeline"): SparkSession = {
    SparkSession.builder()
      .appName(appName)

      // ── Kafka connector ────────────────────────────────────
      // Included in the fat JAR via sbt-assembly (not provided).
      // If running on a cluster that pre-installs spark-kafka, switch to Provided.
      // .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")

      // ── Serialisation ──────────────────────────────────────
      // Kryo is faster than Java serialisation for most Spark operations.
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.kryo.registrationRequired", "false")  // relax for ease-of-use

      // ── Adaptive Query Execution — critical at 200k/sec ───
      // AQE dynamically coalesces shuffle partitions and handles skew joins.
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")

      // ── Shuffle partitions ─────────────────────────────────
      // Default is 200, which is catastrophic at low cardinality.
      // Set to 2× Kafka partition count so downstream shuffles are parallelism-matched.
      .config("spark.sql.shuffle.partitions", (cfg.kafkaPartitions * 2).toString)

      // ── Broadcast join threshold ───────────────────────────
      // Raise from 10MB to 200MB to allow large dim tables to be broadcast.
      // Set lower if executors are memory-constrained.
      .config("spark.sql.autoBroadcastJoinThreshold", "209715200")  // 200 MB

      // ── State store — RocksDB ─────────────────────────────
      // Default HashMapStateStore keeps everything in JVM heap → GC pauses.
      // RocksDB uses off-heap memory → stable GC, handles large state gracefully.
      .config(
        "spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
      )

      // ── Off-heap memory for RocksDB ───────────────────────
      // Must be configured in the executor spec too (spark.executor.memoryOverhead).
      .config("spark.memory.offHeap.enabled", "true")
      .config("spark.memory.offHeap.size", "4g")

      // ── Task fault tolerance ───────────────────────────────
      // 4 retries handles transient: executor eviction, network blips, GC timeouts.
      // After 4 failures the task fails the microbatch → query restarts from checkpoint.
      .config("spark.task.maxFailures", "4")

      // ── Speculation ───────────────────────────────────────
      // Disabled: speculative execution can cause double-writes to ClickHouse.
      // Our idempotency (ReplacingMergeTree) would handle it, but it wastes resources.
      .config("spark.speculation", "false")

      // ── Streaming ─────────────────────────────────────────
      // Stop gracefully: flush in-flight microbatch before shutdown.
      .config("spark.streaming.stopGracefullyOnShutdown", "true")

      // ── S3A for checkpoints ────────────────────────────────
      // Using the committer that's safe for Spark streaming (not the default staging one).
      .config("spark.hadoop.fs.s3a.committer.name", "directory")
      .config("spark.hadoop.mapreduce.outputcommitter.factory.scheme.s3a",
              "org.apache.hadoop.fs.s3a.commit.S3ACommitterFactory")

      .getOrCreate()
  }
}
