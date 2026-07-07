// =====================================================================
// StreamingDemo.scala
// =====================================================================
// Spark 4.1.1 Structured Streaming, runnable locally, no Kafka required.
//
// Covers every item the interviewer might ask about:
//   1. Read a JSON-lines source (with malformed lines) from a watched dir
//   2. Filter / project / cast
//   3. Broadcast-join enrichment (threat-intel lookup)
//   4. Stateful operation — two flavors:
//        a) flatMapGroupsWithState (LEGACY, pre-Spark 4)
//        b) transformWithState     (NEW, Spark 4.x replacement)
//   5. Shuffle-based aggregation with watermark + window
//   6. foreachBatch (per-micro-batch DataFrame access)
//      foreach     (per-row sink, with open/process/close lifecycle)
//   7. Several SQL/DataFrame operations that interviewers like to see
//   8. File sink (Parquet)
//   9. Checkpointing to local disk
//   10. Quarantine / dead-letter handling for malformed JSON
//
// Run from project root:
//   sbt "runMain com.infoblox.prep.StreamingDemo"
//
// Then, to see streaming behaviour, copy the second batch file into the
// watched dir AFTER the job is running:
//   cp data/input/events_batch_2.jsonl data/input/events_batch_2_live.jsonl
// =====================================================================

package prep

import org.apache.spark.sql.{DataFrame, Dataset, Encoders, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{OutputMode, Trigger, GroupStateTimeout, GroupState}
import org.apache.spark.sql.streaming.{StatefulProcessor, StatefulProcessorHandle, TimeMode, ValueState}
import org.apache.spark.sql.types._
import org.apache.spark.broadcast.Broadcast

import java.sql.Timestamp
import scala.concurrent.duration._

// ---------------------------------------------------------------------
// Domain model — case classes for typed Dataset APIs
// ---------------------------------------------------------------------
// Interview point: prefer case classes over Row for stateful code.
// Catalyst still optimizes; you get compile-time safety and IDE help.
// Don't reach for typed Datasets in hot inner loops though — the encoder
// round-trip can break whole-stage codegen. Here we're using them where
// we genuinely need them (state).
case class DnsEvent(
  event_id: String,
  tenant_id: String,
  event_time: Timestamp,
  domain: String,
  query_type: String,
  response_code: String,
  bytes: Long
)

case class EnrichedEvent(
  event_id: String,
  tenant_id: String,
  event_time: Timestamp,
  domain: String,
  query_type: String,
  response_code: String,
  bytes: Long,
  threat_category: String,   // <- added via broadcast join
  is_suspicious: Boolean
)

// State value for the per-tenant session tracker (used in stateful ops)
case class TenantSessionState(
  tenant_id: String,
  first_seen: Timestamp,
  last_seen: Timestamp,
  total_events: Long,
  total_bytes: Long
)

// Output emitted from the stateful operator
case class TenantSessionUpdate(
  tenant_id: String,
  session_duration_ms: Long,
  total_events: Long,
  total_bytes: Long,
  is_session_closed: Boolean
)


// =====================================================================
// MAIN
// =====================================================================
object StreamingDemo {

  def main(args: Array[String]): Unit = {

    // -----------------------------------------------------------------
    // SparkSession
    // -----------------------------------------------------------------
    // Notes for the interview:
    //   - local[*] uses all cores; for predictable demos use local[2].
    //   - Shuffle partitions default to 200, way too many on a laptop —
    //     drop to 4. Common interview gotcha: "your local stream is slow
    //     because of 200 empty shuffle partitions each micro-batch."
    //   - RocksDB state store is preferred over the default HDFS-backed
    //     one for any meaningful state size (faster, off-heap, spillable).
    val spark = SparkSession.builder()
      .appName("InfobloxStreamingPrep")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.streaming.stateStore.providerClass",
              "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
      // Quiet the noise during a demo
      .config("spark.ui.showConsoleProgress", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    // -----------------------------------------------------------------
    // (1) READ — streaming JSON from a watched directory
    // -----------------------------------------------------------------
    // Interview points:
    //  * Structured Streaming's `json` source watches a DIR, not a file.
    //    Each newly-arriving file becomes a micro-batch.
    //  * `multiLine=false` is the default — Spark expects one JSON per
    //    line. A real JSON array `[{...}, {...}]` would need multiLine=true,
    //    which loses streaming benefits.
    //  * Explicit schema is mandatory for streaming sources — schema
    //    inference would require reading data, which the streaming
    //    planner can't do at start time.
    //  * `columnNameOfCorruptRecord` is how we capture malformed lines
    //    instead of silently dropping them. Spark puts the raw bad text
    //    into this column when parsing fails — we route those to a
    //    dead-letter sink.
    val eventSchema = new StructType()
      .add("event_id",      StringType)
      .add("tenant_id",     StringType)
      .add("event_time",    TimestampType)
      .add("domain",        StringType)
      .add("query_type",    StringType)
      .add("response_code", StringType)
      .add("bytes",         LongType)
      .add("_corrupt",      StringType)   // <- catches malformed rows

    val rawStream: DataFrame = spark.readStream
      .schema(eventSchema)
      .option("mode", "PERMISSIVE")               // don't fail on bad rows
      .option("columnNameOfCorruptRecord", "_corrupt")
      .option("maxFilesPerTrigger", "1")          // 1 file = 1 micro-batch (demo friendly)
      .json("data/input/")

    // -----------------------------------------------------------------
    // (10) QUARANTINE — split good vs malformed
    // -----------------------------------------------------------------
    // Interview lesson: NEVER let one bad record kill a streaming job.
    // We split the stream: good rows go forward, bad rows go to a
    // separate sink for ops to inspect. This is the production pattern.
    val malformedStream: DataFrame = rawStream
      .filter($"_corrupt".isNotNull)
      .select(
        current_timestamp().as("quarantined_at"),
        $"_corrupt".as("raw_line")
      )

    val cleanStream: DataFrame = rawStream
      .filter($"_corrupt".isNull && $"event_id".isNotNull)
      .drop("_corrupt")

    // -----------------------------------------------------------------
    // (2) FILTERS + projections + a few SQL ops the interviewer likes
    // -----------------------------------------------------------------
    // Interview point: predicate pushdown matters even in streaming —
    // filters here happen BEFORE the broadcast join, so we enrich fewer
    // rows.
    val filteredStream: DataFrame = cleanStream
      .filter($"query_type".isin("A", "AAAA"))
      .filter($"bytes" > 0)
      // SQL function showcase
      .withColumn("domain_lower", lower($"domain"))
      .withColumn("event_date",   to_date($"event_time"))
      .withColumn("event_hour",   hour($"event_time"))

    // -----------------------------------------------------------------
    // (3) BROADCAST — threat-intel enrichment
    // -----------------------------------------------------------------
    // Interview point: this is THE pattern for joining a stream against
    // a small reference dataset.
    //   * The IOC table is small (~thousands), fits comfortably in
    //     driver memory.
    //   * Broadcasting avoids a shuffle per micro-batch — at 1M events/s
    //     a shuffle join here would be a non-starter.
    //   * For a CHANGING IOC feed in prod, you'd refresh the broadcast
    //     periodically inside foreachBatch (we'll show that pattern too)
    //     or use Flink with broadcast state.
    val iocSeed = Seq(
      ("malware-c2.bad",    "C2"),
      ("phishing-site.bad", "phishing"),
      ("crypto-miner.bad",  "cryptomining")
    )
    val iocMap: Map[String, String] = iocSeed.toMap
    val iocBroadcast: Broadcast[Map[String, String]] =
      spark.sparkContext.broadcast(iocMap)

    // A UDF that looks up the broadcast map. Note: a join would also
    // work here; UDF is shown because interviewers ask about the
    // "broadcast variable" pattern explicitly.
    val lookupThreat = udf { (domain: String) =>
      if (domain == null) "benign"
      else iocBroadcast.value.getOrElse(domain.toLowerCase, "benign")
    }

    val enrichedStream: Dataset[EnrichedEvent] = filteredStream
      .withColumn("threat_category", lookupThreat($"domain_lower"))
      .withColumn("is_suspicious",   $"threat_category" =!= "benign")
      .select(
        $"event_id", $"tenant_id", $"event_time", $"domain",
        $"query_type", $"response_code", $"bytes",
        $"threat_category", $"is_suspicious"
      )
      .as[EnrichedEvent]

    // -----------------------------------------------------------------
    // (5) SHUFFLE — windowed aggregation with watermark
    // -----------------------------------------------------------------
    // Interview points:
    //  * `groupBy(window(...))` triggers a SHUFFLE. This is one of the
    //    few stateful aggregations Spark gives you out of the box.
    //  * `withWatermark` tells the engine how long to wait for late
    //    data before finalizing a window — without it, state grows
    //    unbounded.
    //  * OutputMode.Append on a windowed agg only emits a window
    //    AFTER it has closed (i.e., after watermark passes). For
    //    interactive demos you may prefer Update mode.
    val windowedCounts: DataFrame = enrichedStream
      .withWatermark("event_time", "2 minutes")
      .groupBy(
        window($"event_time", "1 minute"),
        $"tenant_id",
        $"threat_category"
      )
      .agg(
        count("*").as("event_count"),
        sum("bytes").as("total_bytes"),
        approx_count_distinct("domain").as("unique_domains") // sketch fn
      )

    // -----------------------------------------------------------------
    // (4a) STATEFUL — flatMapGroupsWithState (LEGACY, Spark 2.x/3.x)
    // -----------------------------------------------------------------
    // Interview points:
    //  * Deprecated in favor of transformWithState in Spark 4, but
    //    interviewers still ask about it because most production code
    //    out there uses it.
    //  * Gives you full control over per-key state with timeout-driven
    //    eviction.
    //  * `flatMap` variant can emit 0, 1 or many rows per group invocation.
    //    `map` variant emits exactly one.
    val tenantSessionsLegacy: Dataset[TenantSessionUpdate] = enrichedStream
      .groupByKey(_.tenant_id)
      .flatMapGroupsWithState[TenantSessionState, TenantSessionUpdate](
        outputMode    = OutputMode.Update(),
        timeoutConf   = GroupStateTimeout.ProcessingTimeTimeout()
      ) { (tenantId: String,
           events: Iterator[EnrichedEvent],
           state: GroupState[TenantSessionState]) =>

        // Timer expired -> emit final and clear state
        if (state.hasTimedOut) {
          val s = state.get
          state.remove()
          Iterator(TenantSessionUpdate(
            tenant_id           = tenantId,
            session_duration_ms = s.last_seen.getTime - s.first_seen.getTime,
            total_events        = s.total_events,
            total_bytes         = s.total_bytes,
            is_session_closed   = true
          ))
        } else {
          // Fold incoming events into the running session
          val batch = events.toList
          if (batch.isEmpty) Iterator.empty
          else {
            val existing = state.getOption.getOrElse(
              TenantSessionState(tenantId, batch.head.event_time,
                                 batch.head.event_time, 0L, 0L))
            val updated = batch.foldLeft(existing) { (s, e) =>
              s.copy(
                first_seen   = if (e.event_time.before(s.first_seen)) e.event_time else s.first_seen,
                last_seen    = if (e.event_time.after(s.last_seen))   e.event_time else s.last_seen,
                total_events = s.total_events + 1,
                total_bytes  = s.total_bytes + e.bytes
              )
            }
            state.update(updated)
            // Session timeout — emit closure 30s after inactivity
            state.setTimeoutDuration("30 seconds")
            Iterator(TenantSessionUpdate(
              tenant_id           = tenantId,
              session_duration_ms = updated.last_seen.getTime - updated.first_seen.getTime,
              total_events        = updated.total_events,
              total_bytes         = updated.total_bytes,
              is_session_closed   = false
            ))
          }
        }
      }

    // -----------------------------------------------------------------
    // (4b) STATEFUL — transformWithState (NEW in Spark 4.x)
    // -----------------------------------------------------------------
    // Interview points:
    //  * Object-oriented stateful processor — cleaner than the
    //    closure-based flatMapGroupsWithState.
    //  * Supports ValueState, ListState, MapState (real collections).
    //  * Supports per-state-variable TTL (state-level eviction, not
    //    just timer-based).
    //  * Supports multiple named timers per key.
    //  * Replaces both mapGroupsWithState and flatMapGroupsWithState.
    //  * If asked "is flatMapGroupsWithState still recommended?", the
    //    answer is: no, transformWithState is the path forward.
    val tenantSessionsNew: Dataset[TenantSessionUpdate] = enrichedStream
      .groupByKey(_.tenant_id)
      .transformWithState(
        statefulProcessor = new TenantSessionProcessor(),
        timeMode          = TimeMode.ProcessingTime(),
        outputMode        = OutputMode.Update()
      )

    // -----------------------------------------------------------------
    // (6) SINKS — foreachBatch, foreach, and file sinks
    // -----------------------------------------------------------------

    // ---- (a) foreachBatch — full DataFrame access per micro-batch ----
    // Interview points:
    //  * Gives you a real DataFrame inside the streaming sink.
    //  * Lets you write to sinks that don't have native streaming support
    //    (e.g., MySQL, ClickHouse via JDBC, custom REST APIs).
    //  * Lets you write the SAME micro-batch to multiple sinks.
    //  * The batchId parameter enables IDEMPOTENT writes — you can dedup
    //    on (batchId) or use it as part of an upsert key.
    val enrichedQuery = enrichedStream.writeStream
      .outputMode(OutputMode.Append())
      .option("checkpointLocation", "data/checkpoints/enriched")
      .foreachBatch { (batchDf: Dataset[EnrichedEvent], batchId: Long) =>

        if (!batchDf.isEmpty) {
          println(s"\n=== [foreachBatch] batchId=$batchId  count=${batchDf.count()} ===")

          // Cache because we use the DF twice below — common gotcha,
          // each action would re-read the source otherwise.
          batchDf.cache()

          // Sink A: write enriched events as Parquet
          batchDf.write
            .mode("append")
            .partitionBy("tenant_id")
            .parquet("data/output/enriched_parquet/")

          // Sink B: print suspicious activity to console (could be alerting)
          batchDf.filter($"is_suspicious")
            .select("event_id", "tenant_id", "domain", "threat_category")
            .show(20, truncate = false)

          batchDf.unpersist()
        }
      }
      .start()

    // ---- (b) foreach — per-row sink with open/process/close ----
    // Interview points:
    //  * Use foreach when you genuinely need per-row I/O (e.g., calling
    //    an external REST API per row). Otherwise foreachBatch is
    //    almost always more efficient.
    //  * open() runs once per partition per epoch — open your connection
    //    here, NOT inside process(). Common bug.
    //  * Return false from open() to skip this partition (e.g., on retry).
    val alertSinkQuery = enrichedStream.filter($"is_suspicious").writeStream
      .outputMode(OutputMode.Append())
      .option("checkpointLocation", "data/checkpoints/alerts")
      .foreach(new org.apache.spark.sql.ForeachWriter[EnrichedEvent] {
        // partition-level connection (in real code: HTTP client, DB conn)
        override def open(partitionId: Long, epochId: Long): Boolean = {
          // returning true means "process rows in this partition"
          true
        }
        override def process(e: EnrichedEvent): Unit = {
          // In production: HTTP POST to PagerDuty, write to alerts topic, etc.
          println(s"[ALERT] tenant=${e.tenant_id} domain=${e.domain} " +
                  s"category=${e.threat_category} event_id=${e.event_id}")
        }
        override def close(errorOrNull: Throwable): Unit = {
          if (errorOrNull != null) {
            System.err.println(s"[ALERT-SINK] error: ${errorOrNull.getMessage}")
          }
        }
      })
      .start()

    // ---- (c) Windowed-counts sink (shuffle output) ----
    // Console sink shows the SHUFFLE result we built earlier.
    val windowedQuery = windowedCounts.writeStream
      .outputMode(OutputMode.Append())          // Append needs watermark
      .format("console")
      .option("truncate", "false")
      .option("checkpointLocation", "data/checkpoints/windowed")
      .trigger(Trigger.ProcessingTime(15.seconds))
      .start()

    // ---- (d) Quarantine sink ----
    val quarantineQuery = malformedStream.writeStream
      .outputMode(OutputMode.Append())
      .format("json")
      .option("path",              "data/output/quarantine/")
      .option("checkpointLocation", "data/checkpoints/quarantine")
      .start()

    // ---- (e) Stateful-session sink (uses the NEW transformWithState) ----
    val sessionsQuery = tenantSessionsNew.writeStream
      .outputMode(OutputMode.Update())          // Update because state emits per key
      .format("console")
      .option("truncate", "false")
      .option("checkpointLocation", "data/checkpoints/sessions_new")
      .start()

    // We deliberately do NOT start tenantSessionsLegacy as a sink in the
    // demo — running two stateful operators against the same source
    // doubles state cost. It's defined above purely so you can SHOW the
    // legacy API to the interviewer side-by-side with the new one.

    // -----------------------------------------------------------------
    // Tell the user what to do, then await
    // -----------------------------------------------------------------
    println(
      """
        |================================================================
        | StreamingDemo running.
        | Watching:   data/input/
        | Outputs:    data/output/{enriched_parquet,quarantine}/
        | Checkpoints:data/checkpoints/
        |
        | To trigger a new micro-batch while running:
        |   cp data/input/events_batch_2.jsonl data/input/events_live.jsonl
        |
        | Press Ctrl-C to stop.
        |================================================================
        |""".stripMargin)

    spark.streams.awaitAnyTermination()
  }
}


// =====================================================================
// (4b) StatefulProcessor — the NEW transformWithState API
// =====================================================================
// Interview talking points:
//   * Extends StatefulProcessor[K, In, Out]
//   * `init` is called once per task, NOT per key.
//   * `handleInputRows` is per-key per-micro-batch (like mapGroupsWithState).
//   * `handleExpiredTimer` is invoked when timers fire.
//   * State variables (ValueState/ListState/MapState) are created
//     through the handle — they're real, persisted, RocksDB-backed.
//   * import implicits._ inside the class to skip explicit encoders.

class TenantSessionProcessor
  extends StatefulProcessor[String, EnrichedEvent, TenantSessionUpdate] {

  // Declared as @transient because StatefulProcessor is serialized
  // and these references are populated on each executor at init time.
  @transient private var sessionState: ValueState[TenantSessionState] = _

  override def init(
      outputMode: OutputMode,
      timeMode:   TimeMode): Unit = {
    import implicits._  // case-class encoders, no explicit Encoder needed

    // Two ways to create state:
    //   (a) No TTL — simpler, used here:
    sessionState = getHandle.getValueState[TenantSessionState](
      stateName = "tenant_session",
      ttlConfig = org.apache.spark.sql.streaming.TTLConfig.NONE
    )

    // (b) WITH TTL — uncomment to enable per-variable auto-eviction.
    //     This is the killer feature vs flatMapGroupsWithState — eviction
    //     per state variable rather than per group.
    // sessionState = getHandle.getValueState[TenantSessionState](
    //   stateName = "tenant_session",
    //   ttlConfig = org.apache.spark.sql.streaming.TTLConfig(
    //     ttlDuration = java.time.Duration.ofMinutes(5)
    //   )
    // )
  }

  override def handleInputRows(
      key:         String,
      inputRows:   Iterator[EnrichedEvent],
      timerValues: org.apache.spark.sql.streaming.TimerValues
  ): Iterator[TenantSessionUpdate] = {

    val batch = inputRows.toList
    if (batch.isEmpty) return Iterator.empty

    // Read existing state (None if first event for this key)
    val existing: TenantSessionState = Option(sessionState.get())
      .getOrElse(TenantSessionState(
        tenant_id    = key,
        first_seen   = batch.head.event_time,
        last_seen    = batch.head.event_time,
        total_events = 0L,
        total_bytes  = 0L
      ))

    val updated = batch.foldLeft(existing) { (s, e) =>
      s.copy(
        first_seen   = if (e.event_time.before(s.first_seen)) e.event_time else s.first_seen,
        last_seen    = if (e.event_time.after(s.last_seen))   e.event_time else s.last_seen,
        total_events = s.total_events + 1,
        total_bytes  = s.total_bytes + e.bytes
      )
    }

    sessionState.update(updated)

    // Register a processing-time timer 30s out (session-end heuristic).
    // Each key can hold many named timers; we set one named by key here.
    getHandle.registerTimer(timerValues.getCurrentProcessingTimeInMs() + 30000L)

    Iterator(TenantSessionUpdate(
      tenant_id           = key,
      session_duration_ms = updated.last_seen.getTime - updated.first_seen.getTime,
      total_events        = updated.total_events,
      total_bytes         = updated.total_bytes,
      is_session_closed   = false
    ))
  }

  override def handleExpiredTimer(
      key:               String,
      timerValues:       org.apache.spark.sql.streaming.TimerValues,
      expiredTimerInfo:  org.apache.spark.sql.streaming.ExpiredTimerInfo
  ): Iterator[TenantSessionUpdate] = {

    Option(sessionState.get()) match {
      case Some(s) =>
        sessionState.clear()
        Iterator(TenantSessionUpdate(
          tenant_id           = key,
          session_duration_ms = s.last_seen.getTime - s.first_seen.getTime,
          total_events        = s.total_events,
          total_bytes         = s.total_bytes,
          is_session_closed   = true
        ))
      case None =>
        Iterator.empty
    }
  }

  override def close(): Unit = {
    // No resources to close in this example.
  }
}
