# Flink vs Spark (Structured Streaming): direct production summary

This repo compares Spark and Flink for Kafka → processing → sinks (e.g., ClickHouse). Both can do “streaming”, but they optimize for different shapes of problems.

- **Choose Flink** when you need **streaming-native** processing (low/consistent latency, complex state, event-time correctness) and when **streaming is the primary workload**.
- **Choose Spark (Structured Streaming)** when you want a **unified batch + streaming** platform, your org is **lakehouse/SQL-centric**, and **micro-batch latency is acceptable**.

## Key differences that matter in production

## 0) Main-One: Scheduling of resources

The fundamental difference lies in scheduling frequency. [1]
### Spark (Micro-Batch) (without RealTime Mode): Frequent Scheduling [2]
* In standard Spark Structured Streaming , the system behaves like a fast batch processor: [3]
* Job per Batch: Every time a trigger fires (e.g., every 500ms), Spark's driver must plan a new Job, break it into Stages, and schedule Tasks to executors. [2, 4]
* Scheduling Overhead: Even if executors are already running, the driver still goes through the cycle of task serialization, network communication to send tasks, and coordinating batch completion. This "stop-and-go" overhead is what limits micro-batching to ~100ms+ latencies. [4, 5]
* **Databricks "Real-Time Mode" Exception:** Newer optimizations like [Databricks Real-Time Mode](https://www.databricks.com/blog/introducing-real-time-mode-apache-sparktm-structured-streaming) attempt to mitigate this by running long-lived tasks that process data continuously across many smaller "epochs," effectively reducing the constant rescheduling of the entire pipeline. [6, 7]

### Flink (True Streaming): One-Time Scheduling [4]
Flink treats the streaming job as a single, long-running graph: [2]

* Allocation Once: When you start a Flink job, the JobManager allocates TaskManager slots (TM Slots) just once for the entire lifecycle of the query. [8, 9]
* Zero-Overhead Pipelining: Once tasks are deployed, they stay active. There is no "master" scheduling records; instead, records flow through the pipeline via memory buffers as fast as they arrive. [4, 10]
* Continuous Loop: Because the tasks never stop, Flink avoids the CPU and network "tax" of starting new tasks for every batch of data. [2, 4]

### Is Flink still needed?
Yes. While Spark is closing the gap with its "Real-Time Mode" for sub-second latencies, Flink remains the primary choice for: [8]

1. Ultra-Low Latency: If you need single-digit millisecond response times (<10ms). [4, 11]
2. Complex State: Flink's state backend architecture (like RocksDB) is designed to handle terabytes of state without the performance degradation Spark can experience during large stateful checkpoints. [12]
3. Sophisticated Event-Time Logic: Flink offers more powerful windowing (Session windows, custom triggers) and out-of-the-box support for handling late data more gracefully than Spark. [10, 13]

> In short: Use Spark if you want one unified platform for ETL and "fast enough" streaming. Use Flink if your app is a critical, high-performance streaming service where every millisecond counts.

##### References:
1. [https://spark.apache.org](https://spark.apache.org/docs/latest/job-scheduling.html)
2. [https://www.confluent.io](https://www.confluent.io/compare/spark-streaming-vs-flink/)
3. [https://www.databricks.com](https://www.databricks.com/blog/breaking-microbatch-barrier-architecture-apache-spark-real-time-mode)
4. [https://medium.com](https://medium.com/@vndhya/apache-flink-vs-apache-spark-design-distinctions-and-their-implications-a49d62fd0513)
5. [https://www.decodable.co](https://www.decodable.co/blog/comparing-apache-flink-and-spark-for-modern-stream-data-processing)
6. [https://www.databricks.com](https://www.databricks.com/blog/breaking-microbatch-barrier-architecture-apache-spark-real-time-mode)
7. [https://www.databricks.com](https://www.databricks.com/blog/introducing-real-time-mode-apache-sparktm-structured-streaming)
8. [https://flink.apache.org](https://flink.apache.org/2020/12/02/improvements-in-task-scheduling-for-batch-workloads-in-apache-flink-1.12/)
9. [https://nightlies.apache.org](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/finegrained_resource/)
10. [https://www.youtube.com](https://www.youtube.com/watch?v=b7OzGFy2Lhc&t=29)
11. [https://teepika-r-m.medium.com](https://teepika-r-m.medium.com/spark-structured-streaming-programming-model-836633cb1cf3)
12. [https://www.decodable.co](https://www.decodable.co/blog/comparing-apache-flink-and-spark-for-modern-stream-data-processing)
13. [https://www.automq.com](https://www.automq.com/blog/apache-flink-vs-apache-spark-comprehensive-comparison)


## 1) Processing model & latency

- **Flink**: streaming-first runtime (event-at-a-time). Usually chosen when you care about **continuous results** and lower latency variance.
- **Spark Structured Streaming**: **micro-batch** execution model (bounded batches on a trigger). Often excellent for near-real-time pipelines, but the micro-batch boundary can influence **latency floor** and watermark progression.

**Sources**
- Confluent (high-level comparison, good framing of trade-offs): `https://www.confluent.io/compare/spark-streaming-vs-flink/`
- Databricks (Structured Streaming model + production guidance): `https://www.databricks.com/blog/2017/05/18/taking-apache-sparks-structured-structured-streaming-to-production.html`

## 2) Stateful processing & recovery

- **Flink** is commonly picked for **heavy stateful streaming** (sessionization, streaming joins, enrichment with large keyed state) because state + fault-tolerance is a first-class design point (checkpointing, savepoints, state backends).
- **Spark Structured Streaming** supports stateful ops too, but many teams pick it when state is moderate and the main win is **operational simplicity in an existing Spark platform**.

**Sources**
- Flink checkpointing: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/ops/state/checkpointing/`
- Flink savepoints (upgrades/rollback): `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/ops/state/savepoints/`
- Spark Structured Streaming production ops/monitoring: `https://www.databricks.com/blog/2017/05/18/taking-apache-sparks-structured-structured-streaming-to-production.html`

## 3) Event time, watermarks, and late data behavior

- If your correctness hinges on **event time** (late/out-of-order events, windowing, temporal joins), **Flink’s streaming-native model** is often a more natural fit for continuously advancing watermarks and event-time driven computation.
- Spark Structured Streaming supports **event-time + watermarks**, and it’s widely used successfully—just remember it’s still executed as **micro-batches**, which can affect how quickly watermarks advance and when state is cleaned up.

**Sources**
- Spark watermarking deep dive: `https://www.databricks.com/blog/feature-deep-dive-watermarking-apache-spark-structured-streaming`
- Databricks watermark docs (reference): `https://docs.databricks.com/en/structured-streaming/watermarks.html`

## 4) Exactly-once vs end-to-end “effectively once”

- Both ecosystems talk about “exactly-once”, but in practice it depends on **sources + sinks + failure modes**.
- **Kafka ↔ Kafka** can often be done with strong guarantees.
- For **DB/JDBC sinks (including many ClickHouse patterns)**, production designs frequently rely on **idempotency/dedup** (keys + upserts/merge-tree) rather than assuming strict EOS across the sink boundary.

**Sources**
- Flink Kafka sink delivery guarantees: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/connectors/datastream/kafka/#kafka-sink`
- Flink fault tolerance model (checkpoint-based): `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/learn-flink/fault_tolerance/`

## 5) Ecosystem fit: “streaming platform” vs “analytics platform”

- **Choose Flink** if you are building a **stream processing platform** where streaming is the default and the business value comes from real-time computation.
- **Choose Spark** if you’re primarily an **analytics/lakehouse** org and want streaming as part of a broader batch + SQL + ML workflow and governance model.

**Sources**
- Netflix TechBlog (stream processing platform patterns using Flink in “Data Mesh”):
  - `https://netflixtechblog.com/data-mesh-a-data-movement-and-processing-platform-netflix-1288bcab2873`
  - `https://netflixtechblog.com/streaming-sql-in-data-mesh-0d83f5a00d08`
- Databricks customer story (Structured Streaming in production): `https://www.databricks.com/customers/freewheel/spark-structured-streaming`

## Practical recommendations (quick decision guide)

- **Pick Flink** if you have:
  - strict latency SLOs (sub-second consistently),
  - complex stateful streaming (large keyed state, long windows, sessionization),
  - event-time correctness as a core requirement,
  - frequent streaming upgrades/rollbacks where savepoints are part of the workflow.
- **Pick Spark Structured Streaming** if you have:
  - an existing Spark platform and want streaming with minimal new operational surface area,
  - lakehouse/table-first pipelines,
  - acceptable micro-batch latency (often hundreds of ms to seconds, depending on trigger + load),
  - teams that prefer SQL/DataFrame workflows end-to-end.

## Extra reading (balanced, production-oriented)

- Streamkap (migration perspective; useful for pros/cons checklist): `https://streamkap.com/resources-and-guides/spark-to-flink-migration/`
- Confluent comparison (helps stakeholders understand “why not Spark Streaming?” quickly): `https://www.confluent.io/compare/spark-streaming-vs-flink/`

