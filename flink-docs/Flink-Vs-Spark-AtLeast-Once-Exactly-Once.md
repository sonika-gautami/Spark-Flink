
---

# Spark — At-Least-Once

## Pre-Requisites

```text id="m5q8tx"
- checkpointLocation configured
- replayable source
- sink may be non-transactional
```

---

## Exceptions / Limitations

```text id="q2v7pn"
Duplicates possible if:
- failure occurs after sink write
- before checkpoint completion

Common with:
- console
- logs
- REST APIs
- simple JDBC writes
```

---

## How Spark Assures It

```text id="x9m3kr"
Spark tracks:
- source offsets
- checkpointed progress

Failure:
restore checkpoint
   ↓
replay source offsets
```

Duplicates may occur externally.

---

## Code Example (Scala)

```scala id="j4p8vn"
val df = spark.readStream
  .format("kafka")
  .option("subscribe", "orders")
  .load()

df.writeStream
  .format("console")
  .option("checkpointLocation", "/tmp/chk")
  .start()
```

---

# Spark — Exactly-Once

## Pre-Requisites

```text id="u7m1qc"
REQUIRED:
- replayable source
- checkpointLocation
- transactional/idempotent sink

Examples:
- Delta Lake
- Iceberg
- Kafka Transactions
```

---

## Exceptions / Limitations

```text id="v5k9pr"
NOT possible with:
- console sink
- stdout/logging
- fire-and-forget APIs
- non-transactional systems
```

---

## How Spark Assures It

```text id="z3n6tx"
Spark coordinates:
- source offsets
- state checkpoints
- sink commit protocol

Flow:
read offsets
   ↓
process batch
   ↓
checkpoint state/offsets
   ↓
atomic sink commit
```

Failure:

```text id="t8p4mq"
restore checkpoint
   ↓
replay only uncommitted data
```

---

## Code Example (Scala)

```scala id="s1v7pk"
val df = spark.readStream
  .format("kafka")
  .option("subscribe", "orders")
  .load()

df.writeStream
  .format("delta")
  .option("checkpointLocation", "/tmp/chk")
  .start("/data/orders")
```

---

# Spark — Custom Exactly-Once Sink

## Important Difference

```text id="r6m2vp"
Spark does NOT provide generic
TwoPhaseCommitSinkFunction like Flink.
```

Instead Spark relies on:

* DataSource V2 Writer APIs
* Commit Protocols
* Idempotent sink design

---

## Spark Internal Commit Flow

```text id="f2q8tx"
Task writes temporary output
    ↓
TaskCommit
    ↓
Driver coordinates global commit
    ↓
Atomic publish/commit
```

---

## Spark Interfaces

Typical APIs:

```scala id="y8n4pr"
DataWriter
WriterCommitMessage
BatchWrite
StreamingWrite
```

Sink implements:

* commit()
* abort()

But:

* less streaming-native than Flink
* more batch/file-commit oriented

---

## Spark Sink Example Concept

```scala id="p4v9mq"
class CustomWriter extends DataWriter[Row] {

   def write(row: Row): Unit

   def commit(): WriterCommitMessage

   def abort(): Unit
}
```

Spark coordinates:

* task commit
* global commit
* retry handling

---

# Flink — At-Least-Once

## Pre-Requisites

```text id="n1x7pk"
- checkpointing enabled
- replayable source
- sink may be non-transactional
```

---

## Exceptions / Limitations

```text id="w6m3qt"
Duplicates possible after:
- restart
- replay
- retries
```

---

## How Flink Assures It

```text id="c8v5pn"
Flink restores:
- operator state
- source offsets

Failure:
restore checkpoint
   ↓
replay events
```

Duplicates possible externally.

---

## Code Example (Java)

```java id="h4q8vr"
env.enableCheckpointing(5000);

env.getCheckpointConfig()
   .setCheckpointingMode(
      CheckpointingMode.AT_LEAST_ONCE);

stream.print();
```

---

# Flink — Exactly-Once

## Pre-Requisites

```text id="u3n9tx"
REQUIRED:
- checkpointing enabled
- transactional/checkpoint-aware sink
- replayable source
```

---

## Exceptions / Limitations

```text id="j5p2mq"
NOT possible with:
- console sink
- stdout/logging
- non-transactional systems
```

---

## How Flink Assures It

```text id="v9m4pk"
Flink uses:
- checkpoint barriers
- operator snapshots
- transactional sink coordination

Flow:
barrier
  ↓
snapshot state
  ↓
preCommit
  ↓
checkpoint success
  ↓
commit
```

---

## Code Example (Java)

```java id="q7x1vr"
env.enableCheckpointing(5000);

env.getCheckpointConfig()
   .setCheckpointingMode(
      CheckpointingMode.EXACTLY_ONCE);

KafkaSink<String> sink =
    KafkaSink.<String>builder()
      .setDeliveryGuarantee(
          DeliveryGuarantee.EXACTLY_ONCE)
      .setTransactionalIdPrefix("txn-")
      .build();

stream.sinkTo(sink);
```

---

# Flink — Custom Exactly-Once Sink

## Framework-Level Support

```text id="t4m8pn"
Flink provides native
Two-Phase Commit sink abstraction.
```

---

## Internal Flow

```text id="r2q6tx"
beginTransaction()
   ↓
write temporary records
   ↓
checkpoint barrier
   ↓
preCommit()
   ↓
checkpoint success
   ↓
commit()

Failure:
abort()
```

---

## Flink Interface

Older API:

```java id="x8v3pk"
TwoPhaseCommitSinkFunction
```

Newer APIs:

* `Sink`
* `SupportsCommitter`
* `CommittingSinkWriter`

---

## Custom Sink Example

```java id="m5n9vr"
class MySink
 extends TwoPhaseCommitSinkFunction<...> {

   beginTransaction()

   invoke()

   preCommit()

   commit()

   abort()
}
```

---

# Biggest Architectural Difference

| Area                          | Spark              | Flink                |
| ----------------------------- | ------------------ | -------------------- |
| Streaming Origin              | Batch-evolved      | Streaming-native     |
| Recovery Model                | Replay-centric     | Snapshot-centric     |
| Sink API Style                | Commit protocol    | Transaction protocol |
| Generic Exactly-Once Sink API | No                 | Yes                  |
| Custom 2PC Sink Support       | Limited/indirect   | Native               |
| Runtime Coordination          | Driver/task commit | Checkpoint barriers  |

---

# Final Mental Model

# Spark

```text id="y2m8qc"
Exactly-once mostly delegated
to sink commit protocols.
```

---

# Flink

```text id="n7v4pr"
Exactly-once is native runtime protocol
integrated with checkpoint barriers.
```



# Flink
## The Core Mechanism: Chandy-Lamport Distributed Snapshots

Flink's exactly-once is built on the **Asynchronous Barrier Snapshotting (ABS)** algorithm — a variant of Chandy-Lamport (1985) adapted for streaming dataflows. Here's how it works step-by-step:

### Step 1: Barriers Are Injected Into the Stream

The JobManager (Flink's coordinator) periodically tells **sources** to inject special markers called **checkpoint barriers** into the data stream. A barrier is essentially a tiny record that says: "I am barrier N. Everything before me belongs to checkpoint N. Everything after me belongs to checkpoint N+1."

```
Stream:  ... r5  r4  r3 ──[Barrier N]── r2  r1  ...
                          ↑
                  (flows with the data)
```

### Step 2: Barriers Flow With the Data Through the DAG

As each operator receives a barrier on its input channel:

1. It **snapshots its local state** (offsets, window contents, keyed state, etc.) asynchronously to durable storage (S3, HDFS, etc.).
2. It **forwards the barrier downstream** to the next operator.
3. It **keeps processing records** — the snapshot happens in the background.

### Step 3: Barrier Alignment (For Multi-Input Operators)

If an operator has multiple input streams (e.g., a join), it needs all inputs to reach the same checkpoint before snapshotting. So when barrier N arrives on input A:

- It **buffers** any post-barrier records from input A.
- It **keeps consuming** input B until B's barrier N also arrives.
- Once both align → snapshot taken → barrier forwarded → buffered records released.

(Flink also has "unaligned checkpoints" which skip buffering and snapshot in-flight data instead — trades storage for lower latency under backpressure.)

### Step 4: Checkpoint Completes

When the sink operator acknowledges barrier N, the JobManager marks checkpoint N as **complete**. Only now is it considered durable.

## Now Your Specific Question

> **If checkpointing is at 5 minutes and the task fails at the 3rd minute, will the first two minutes be reprocessed?**

**Yes — those 3 minutes of work are replayed, BUT the output is still exactly-once.** Here's the critical distinction:

### What Actually Happens on Failure

Let's say:
- **t=0**: Checkpoint N completes successfully. Source offset saved = Kafka offset 1000. All operator state at this point is durable.
- **t=0 to t=3min**: Records 1001 → 5000 flow through. Operators update state, emit outputs.
- **t=3min**: Task fails. 💥

**Recovery sequence:**

1. JobManager detects failure.
2. **Entire job is rolled back** to last completed checkpoint (N).
3. All operator state is **restored** from checkpoint N's snapshot.
4. **Sources rewind** to the saved offset (Kafka offset 1000).
5. Processing **restarts from offset 1000** — records 1001 → 5000 are read again.

So yes, **those 3 minutes of records ARE reprocessed**. The computation is repeated.

## Then How Is It "Exactly-Once"?
> **"each record affects the final state and output exactly once."** 
> - The data will be re-processed in case of failure but, failed one is **not committed to sink**.


### 1. State Restoration Is Atomic
When you restore from checkpoint N, you get back the *exact* state as of offset 1000. The aggregations, window contents, and keyed state are pristine. Reprocessing records 1001–5000 brings the state forward deterministically — you end up in the same place you would have been without the failure.

### 2. Sink-Side Mechanisms Prevent Duplicate Outputs

**This is where it gets interesting.** The sources can replay, but if the sink already wrote some of records 1001–5000 to Kafka/a database before the crash, you'd get duplicates without protection. Flink solves this in one of two ways:

**A) Transactional sinks (two-phase commit):**
- Sink writes outputs during the checkpoint as a **pending transaction**.
- Only **commits** the transaction when the checkpoint is acknowledged complete.
- On failure: pending (uncommitted) transactions are **aborted** → downstream never sees them.
- On replay: the sink starts a new transaction → eventually commits when the next checkpoint succeeds.

Kafka's transactional producer and JDBC sinks with XA work this way. Flink's `TwoPhaseCommitSinkFunction` is the abstraction.

**B) Idempotent sinks:**
- Sink uses deterministic keys (e.g., `(event_id, timestamp)` as primary key).
- Replaying records produces the same writes → upserts overwrite cleanly → no duplicates observable.

### 3. End-to-End Exactly-Once Requires Both

The chain is:
```
Replayable source (Kafka) + State checkpoint + Transactional/idempotent sink = Exactly-once
```

If your sink is just `println()` or a non-transactional HTTP POST, you'll see duplicate output on replay — Flink can't make a non-transactional sink exactly-once. The framework guarantees state correctness; the sink must guarantee output correctness.

## Practical Implications

**The "5-minute checkpoint" reality:**
- After failure, you replay up to 5 minutes of records. This is **reprocessing cost**, not **correctness cost**.
- During those 3 minutes of replay, downstream consumers see **no new data** (transactions held open) — this is **latency cost during recovery**.
- The downstream view eventually catches up, and the result is identical to a no-failure run.

**How to tune this:**
- **Shorter checkpoint interval** (e.g., 30s) → less replay work, but more snapshot overhead.
- **Incremental checkpoints** (RocksDB backend) → snapshots only changed state → cheap to do frequently.
- **Unaligned checkpoints** → faster completion under backpressure, at cost of storing in-flight buffered data.
- **Local recovery** → keep a copy of state on the TaskManager's local disk so restart doesn't always pull from remote storage.

## Contrast With Spark's Approach
For comparison: 
- Spark Structured Streaming achieves exactly-once via **checkpointed offsets + idempotent writes + WAL replay**. 
- On failure, Spark re-executes the failed micro-batch (or in RTM, the failed execution window). The mechanism is conceptually similar 
  - — replay from last good checkpoint + idempotent sinks
  - — but Flink's barrier-based approach gives **lower-overhead, more frequent snapshots** because state can be checkpointed asynchronously and per-operator rather than per-batch.