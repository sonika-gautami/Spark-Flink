# State summary: Spark vs Flink (with/without RocksDB, with/without checkpoint)

This is a practical summary of **where “state” lives at runtime** and **what makes it recoverable**.

## Definitions (shared)

- **Stateful ops**: operators that must remember past events to compute correct results (e.g., keyed aggregations, joins, dedup, timers).
- **Checkpointing**: writing enough metadata + state snapshots/logs to **durable storage** so a job can **recover** after failure.
- **RocksDB**: a local embedded key-value store (native/off-heap + local files) often used to manage **large state** with lower JVM heap/GC pressure or without needing an enormous JVM heap (which would otherwise trigger heavy GC or OOM).
  - Spark-RocksDB: Runtime (fast path): state is kept in a local RocksDB instance on each executor (native/off-heap + local disk files).
  - Flink-Embedded-RocksDB: Local to each TaskManager: RocksDB stores state in a local directory (disk) and uses native/off-heap memory for caches/buffers.
    - This is per subtask (each subtask owns its partition of keyed state).
- **Off-heap memory**: RAM that’s allocated outside the JVM heap (native memory), not persisted storage;
  - Memory allocated in native space (e.g., direct buffers / C++ malloc), not as Java objects on the JVM heap.
  - Caveat: off-heap still counts toward your process/container memory; you must size managed/native memory (RocksDB block cache, memtables, etc.) properly.

## Spark (Structured Streaming, micro-batch)

### When does Spark create state?

- **Stateful ops**: `groupBy` aggregations (often with windows), stream-stream joins, `dropDuplicates` (usually with watermark), `mapGroupsWithState` / `flatMapGroupsWithState`.
  - In Structured Streaming, state is updated each trigger (each micro-batch, or each continuous epoch) when new data arrives and those operators need past data to produce correct results.
- **Stateless ops**: select/filter/map-only pipelines do **not** create a state store.

### What “checkpoint” means in Spark

- The `checkpointLocation` is the **durable source-of-truth** for recovery:
  - offsets / progress logs
  - commit logs
  - state store data (only for stateful queries)

### Spark matrix

| Spark query type | RocksDB state store | Checkpointing | Runtime state location | Durable/recoverable state location | What happens on failure |
|---|---:|---:|---|---|---|
| Stateless | N/A | OFF | none | none | restarts may reprocess; no reliable progress tracking |
| Stateless | N/A | ON | none | `checkpointLocation` (offsets/commits) | resumes from checkpointed progress |
| Stateful | OFF (default state store) | OFF | in-memory + local executor temp files | none | state is effectively lost; recovery not reliable |
| Stateful | OFF (default state store) | ON | in-memory + local executor temp files | `checkpointLocation` (state + progress) | restores state + resumes from checkpoint |
| Stateful | ON (RocksDB provider) | OFF | local executor RocksDB (native/off-heap + local disk) | none | local RocksDB is not a durable guarantee; recovery not reliable |
| Stateful | ON (RocksDB provider) | ON | local executor RocksDB (native/off-heap + local disk) | `checkpointLocation` (state + progress) | restores from checkpoint and rebuilds runtime RocksDB state |

## Flink (true streaming)

### When does Flink create state?

- **Stateful ops**: keyed state (e.g., `ValueState/MapState`), windows, joins, CEP, timers, async patterns that maintain per-key info.
- **Stateless ops**: map/filter-only pipelines do **not** maintain operator state.

### What “checkpoint” means in Flink

- Checkpoints/savepoints are **durable snapshots** written to configured **checkpoint storage** (e.g., S3/HDFS).
- Exactly-once semantics typically rely on checkpointing plus compatible sources/sinks.

### Flink matrix

| Flink job type | State backend | Checkpointing | Runtime state location | Durable/recoverable state location | What happens on failure |
|---|---|---:|---|---|---|
| Stateless | any | OFF | none | none | restarts from source defaults; no exactly-once recovery |
| Stateless | any | ON | none | checkpoint storage (mostly progress/metadata) | resumes consistently from checkpoints |
| Stateful | Heap backend | OFF | JVM heap | none | state lost on failure; correctness not preserved |
| Stateful | Heap backend | ON | JVM heap | checkpoint storage (state snapshots) | restores heap state from checkpoint |
| Stateful | RocksDB backend | OFF | local TaskManager RocksDB (native/off-heap + local disk) | none | local RocksDB is not a durable guarantee; state lost if job/TM fails |
| Stateful | RocksDB backend | ON | local TaskManager RocksDB (native/off-heap + local disk) | checkpoint storage (RocksDB state snapshots) | restores state from checkpoint and continues |

## Takeaways (one-liners)

- **RocksDB changes runtime storage + GC behavior; it does not replace checkpoints.**
- **Checkpointing is what makes state durable and recoverable** (in both Spark and Flink).
- For **stateful** pipelines, running with **checkpoint OFF** is generally **not production-safe** if correctness after failures matters.

