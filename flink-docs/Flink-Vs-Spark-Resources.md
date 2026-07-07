## Spark vs Flink (Streaming Execution Notes)

### Spark Structured Streaming: micro-batch by default
- **Default model**: Spark Structured Streaming is primarily **micro-batch** (a fast loop of short batch jobs).
- **Minimum time between batches**:
  - **`trigger(0 seconds)`** means “start the next batch immediately after the previous one finishes”.
  - In practice, end-to-end latency is typically bounded by **batch scheduling + coordination overhead**, so you often see **~100ms–500ms+** even when your trigger interval is very small.
- **What “500 ms trigger” looks like** (mental model):
  - **Driver** plans a micro-batch → builds stages → schedules tasks on executors.
  - **Tasks** read from Kafka (offset range for that batch) → process → shuffle by partitions → write to sink.
  - Next trigger repeats: Spark re-runs the scheduling/planning loop again for the next offset range.

### Spark “continuous/real-time” options (and why they still differ from Flink)
- **Continuous processing mode (Spark 2.3+, experimental)**:
  - Uses long-running tasks (more Flink-like), but is **limited in operator support** and **rarely used** in production for complex stateful workloads.
- **Databricks “Real-time mode”**:
  - Targets sub-second latency by reducing the micro-batch barrier (internally often still “epochs” / optimized micro-batches), but it’s **not the same as a pure record-at-a-time engine** in the general open-source Spark sense.

### Flink DataStream: true streaming (long-running job graph)
- **Default model**: Flink jobs are **long-running streaming graphs**.
- **How a Kafka source typically maps**:
  - Parallel source subtasks (in TM slots) consume Kafka partitions; each subtask usually owns **one or more partitions** (depending on source parallelism vs partitions).
- **Record flow** (mental model):
  - Source pulls records → pushes them through operators immediately.
  - Operators run continuously; data is pipelined through network buffers.
  - Shuffles happen at `keyBy` / repartition boundaries; downstream subtasks keep processing continuously.

### What if a new Kafka record arrives while Flink is still processing the previous record?
- **Per subtask, processing is sequential**: a single operator chain in one subtask processes records one-by-one (it won’t “skip ahead” within that same thread).
- **Buffering happens**: new records queue up in **Kafka consumer buffers** and/or Flink’s **network/input buffers**.
- **Backpressure propagates**: if downstream operators are slow and buffers fill, Flink applies **backpressure** upstream, effectively slowing the source consumption rate.

### Scheduling / resource-allocation difference (key reason latency differs)
- **Spark micro-batch exception Real-Time Mode**:
  - **Job/stage/task scheduling repeats every batch** (even if executors are already running).
  - That repeated driver-side planning + task dispatch is the classic “micro-batch tax”.
- **Flink streaming**:
  - **Slots are allocated once** when the job starts; subtasks stay deployed.
  - There is no per-batch job scheduling loop; records just keep flowing.



### Is Flink still needed if Spark has “real-time mode”?
- **Choose Spark** when:
  - You want a unified engine for **batch + streaming + SQL**, and **sub-second** latency is “good enough”.
  - You’re already standardized on the Spark ecosystem and operational model.
- **Choose Flink** when:
  - You need **consistently lower latency** and smoother tail latencies under load.
  - You rely heavily on **long-lived state**, complex event-time processing, and fine-grained streaming control.
  - You want a streaming-first runtime where the job is **naturally continuous** (not a rapid series of batch jobs).

---

## References
- Spark Structured Streaming triggers (Databricks docs): https://docs.databricks.com/aws/en/structured-streaming/triggers
- Spark “Real-time mode” architecture (Databricks blog): https://www.databricks.com/blog/breaking-microbatch-barrier-architecture-apache-spark-real-time-mode
- Spark job scheduling (Apache Spark docs): https://spark.apache.org/docs/latest/job-scheduling.html
- Flink DataStream execution mode (Flink docs): https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/execution_mode/
- Spark vs Flink comparison (Confluent): https://www.confluent.io/compare/spark-streaming-vs-flink/
- AWS Spark vs Flink comparison: https://aws.amazon.com/blogs/big-data/a-side-by-side-comparison-of-apache-spark-and-apache-flink-for-common-streaming-use-cases/


---
## "Real-Time Mode"

- "Real-Time Mode" is specifically a feature introduced in Databricks' Enhanced Spark (rather than open-source Apache Spark),
- Later GA in Apache Spark 4.1.0
- it functions very differently from traditional micro-batching.
- Here is the technical breakdown of how Spark Real-Time Mode fills the gap between micro-batching and Flink:
## 1. The Scheduling Shift

* **The Problem it Solves**: In standard Spark, the Driver is a bottleneck. It has to coordinate every task for every batch.
* **The RTM Solution:** It uses Asynchronous Task Scheduling. 
  * Instead of waiting for Batch A to finish before scheduling Batch B, **the Driver schedules "infinite" tasks that stay resident on the executors**. 
  * This removes the "scheduling tax" (serialization, network RTT) from the critical path of data processing.

### 2. Micro-batching Logic on "Permanent" Infrastructure
- Unlike Flink, which treats data as an individual record stream, Spark RTM is technically Continuous Processing with Micro-batch Semantics:

* **Resource Allocation:** Like Flink, it allocates executor slots once at the start.
* **Execution:** Tasks run in a loop. They poll Kafka, process data, and hand it to the next stage via memory-to-memory transfer without stopping.
* **The "Batch" is now just a Marker:** The "batch" still exists, but only as a logical boundary for offset management and checkpointing (the "Epoch"). It no longer dictates when the CPU starts or stops working.

### 3. Comparing the Three (Technical Nuances)

| Feature | Spark Micro-Batch | Spark Real-Time Mode (RTM) | Flink |
|---|---|---|---|
| Task Model | Ephemeral: Task dies when batch ends. | Resident: Task stays alive across batches. | Persistent: Task is a long-running process. |
| Driver Involvement | High: Coordinates every single task start/stop. | Low: Sets up tasks once; only manages checkpoints. | Minimal: Only handles failures/checkpoints. |
| Data Movement | Pull-based: Each stage pulls from the previous. | Push-based: Pipelined between stages. | Push-based: Native streaming buffers. |
| Latency Limit | ~100ms (Driver overhead). | ~10ms - 50ms (Network/I/O limited). | <10ms (Native record-at-a-time). |

### The "Missing Link" Summary
- Spark RTM is essentially Spark trying to behave like Flink by keeping executors "hot" and tasks "running" permanently.
- However, Flink still holds an edge because its State Backend (RocksDB/Incremental) is natively built for this persistent loop, 
  - whereas Spark RTM still has to periodically reconcile state back to a centralized checkpoint (like S3/ADLS), which can cause "micro-stutter" that Flink's asynchronous snapshotting avoids.

