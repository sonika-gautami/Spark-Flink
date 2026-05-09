## Spark & Flink: State, Checkpoint, Savepoint, RocksDB (notes)

This note summarizes the concepts discussed in this chat and how they apply to **Spark Structured Streaming** and **Apache Flink**.

---

## 1) Core definitions (tool-agnostic)

- **State**
  - The *live, evolving data* a streaming job maintains to produce correct results.
  - Created by **stateful** operators such as windows, joins, deduplication, sessionization, “last value per key”, etc.

- **Checkpoint**
  - A *durable snapshot* that allows the job to recover after failure/restart.
  - Typically contains:
    - **progress/offsets** (how far the job has read)
    - **operator state** (what has been computed/remembered so far)
    - query/job metadata needed to resume consistently

- **Savepoint** (Flink-specific term in common usage)
  - A *manually triggered* snapshot primarily for **planned operations**:
    - upgrades, rescaling, migrations
  - Operationally managed artifact (kept/cleaned up intentionally).

Simple mental model:
- **State** = what the job is using *right now*
- **Checkpoint/Savepoint** = what the job *stores durably* so it can come back after something changes or breaks

---

## 2) Spark Structured Streaming

### 2.1 Spark “state” (where it lives)

- Spark maintains state for stateful operators (e.g., window aggregation with watermark, stream-stream join, `mapGroupsWithState`).
- The live state is managed by a **state store** implementation.

### 2.2 Spark “checkpoint”

- Spark uses a **checkpoint location** (a directory) configured per streaming query via:
  - `.option("checkpointLocation", "...")`
- This checkpoint directory is the durable source of truth for recovery and typically contains:
  - **offset logs / commit logs** (progress)
  - **state store snapshots/deltas** (for stateful queries)
  - metadata

Important:
- Checkpoint is **per query**. If you run two independent `writeStream`s, they should not share the same checkpoint location.

### 2.3 If `spark.sql.streaming.stateStore.providerClass` is NOT set

- Spark still manages state (for stateful operations).
- It uses its **default built-in state store provider**.
- The state store’s persisted snapshots/deltas are stored under the **query’s checkpoint location** (Spark lays out internal subdirectories beneath it).

### 2.4 RocksDB in Spark (state store provider)

- Setting:
  - `spark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider`
  switches Spark’s state store to **RocksDB-backed** storage.
- Why use it:
  - reduces JVM heap pressure and GC pauses for large state
  - often more stable for heavy windowing/state workloads
- Trade-offs:
  - needs fast local disk and enough memory overhead
  - more I/O tuning considerations

---

## 3) Flink

### 3.1 Flink “state” (and whether it’s automatic)

- Flink maintains state **only if** your job uses stateful operators.
- State is “automatic” in the sense that you use stateful APIs/operators and Flink manages the lifecycle, but **durable recovery is not automatic** unless you configure checkpointing.

Types:
- **Keyed state**: scoped per key after `keyBy(...)` (most common).
- **Operator state**: scoped to the operator instance (e.g., some source-related state).

### 3.2 Flink “checkpoint”

- **Checkpointing is not enabled by default**; you typically enable/configure it.
- A checkpoint is an **automatic periodic snapshot** used for **fault tolerance**.
- On failure, Flink restores from the latest completed checkpoint and resumes sources from the corresponding positions.

### 3.3 Flink “savepoint”

- A **savepoint** is a **manually triggered** snapshot used for controlled operations:
  - job upgrade, rescale, migration
- Common workflow:
  - trigger savepoint → stop job (with savepoint) → deploy new job → restore from savepoint

### 3.4 RocksDB in Flink (state backend)

Flink can store state differently depending on the chosen state backend:

- **With RocksDB**
  - State is stored in embedded **RocksDB** on TaskManager local disk (with caching).
  - Pros: handles very large state, avoids huge JVM heap usage, usually more stable at scale.
  - Cons: disk I/O overhead, tuning required (memory, compaction, local disk performance).

- **Without RocksDB (heap/in-memory)**
  - State is kept primarily in the JVM heap.
  - Pros: fast and simple for small/medium state.
  - Cons: large state can cause heavy GC/OOM risk.

Regardless of backend:
- **Checkpoints/savepoints** are the durable mechanism for recovery/migration; the backend affects performance and local behavior.

---

## 4) Quick comparison

- **Spark**
  - checkpoint location is configured per query
  - state store persists state under checkpoint path for recovery
  - RocksDB can be used as the state store provider (Spark 3.x)

- **Flink**
  - state is managed by state backend (heap or RocksDB commonly)
  - checkpoints are periodic and must be enabled/configured for durable recovery
  - savepoints are manual snapshots for upgrades/rescaling/migrations

