# Spark 4.1.1 Structured Streaming — Interview Prep Demo

A single, runnable Scala project covering every Spark Streaming concept a Senior/Staff interviewer is likely to probe. Built against **Spark 4.1.1**, **Scala 2.13**, **Java 17**.

---

## What this covers

| # | Ask | Implemented in |
|---|---|---|
| 1 | Read JSON (with malformed lines) from a watched dir | `spark.readStream.json(...)` with `PERMISSIVE` mode + `_corrupt` column |
| 2 | Filters / projections | `.filter`, `.withColumn`, `.select` |
| 3 | Broadcast map for enrichment | `sparkContext.broadcast(iocMap)` + UDF lookup |
| 4 | Stateful operation (both APIs) | `flatMapGroupsWithState` *(legacy)* **and** `transformWithState` *(Spark 4.x)* |
| 5 | Shuffle-based aggregation | `groupBy(window(...), ...)` with watermark |
| 6 | `foreachBatch`, `foreach` | both shown |
| 7 | SQL function showcase | `lower`, `to_date`, `hour`, `approx_count_distinct` |
| 8 | File sink | Parquet (enriched), JSON (quarantine) |
| 9 | Local checkpointing | `data/checkpoints/...` |
| 10 | Dead-letter / quarantine pattern | malformed rows split off via `_corrupt is not null` |

---

## Prereqs

- **Java 17 or 21** (Spark 4.x dropped Java 11)
- **sbt 1.10+**
- macOS or Linux. (Windows works but needs `winutils.exe` on the path.)

Verify:
```bash
java -version    # should print 17.x or 21.x
sbt --version    # 1.10.x
```

---

## Project layout

```
spark-demo/
├── build.sbt
├── project/
│   └── build.properties
├── src/main/scala/com/infoblox/prep/
│   └── StreamingDemo.scala
└── data/
    └── input/
        ├── events_batch_1.jsonl      # initial file (picked up on start)
        └── events_batch_2.jsonl      # do NOT drop this in yet — copy it after the job starts
```

After running, you'll also see `data/output/` and `data/checkpoints/`.

---

## Run

```bash
cd spark-demo
sbt "runMain com.infoblox.prep.StreamingDemo"
```

First boot takes ~30s (dependency download, JVM warmup). Once you see:

```
StreamingDemo running.
Watching: data/input/
```

…the first micro-batch will process `events_batch_1.jsonl`.

## To see the streaming behaviour

In a **second terminal**, drop the second batch file into the watched directory **with a different name** (Spark tracks seen filenames):

```bash
cp data/input/events_batch_2.jsonl data/input/events_live_001.jsonl
```

Within ~15 seconds you'll see new output. Drop more files to keep micro-batches flowing.

To verify checkpointing works: Ctrl-C the job, then re-run. Spark will resume from where it left off (it won't re-read `events_batch_1.jsonl`).

---

## What the interviewer is likely to ask, mapped to the code

### "Walk me through how Spark reads streaming JSON."
→ Lines 95–119. Key points:
- Source watches a **directory**, not a file
- Schema must be **explicit** (no inference in streaming)
- `maxFilesPerTrigger=1` makes each file its own micro-batch (good for demos; in prod set it higher)
- `PERMISSIVE` + `columnNameOfCorruptRecord` is how you capture malformed rows instead of silently dropping or crashing

### "What happens when a row is malformed?"
→ Lines 122–135. We split the stream: malformed rows are routed to a **quarantine sink** (JSON files), good rows continue. The lesson — *never let one bad record kill a streaming job*.

### "Why broadcast and not a join?"
→ Lines 161–186. Broadcast variable + UDF beats a streaming join here because:
- The IOC table is small and slowly-changing (broadcast it once at start)
- A streaming-static join would still need a shuffle on the streaming side
- For a continuously-updated IOC feed, you'd refresh inside `foreachBatch`, or move to Flink with broadcast state

### "Walk me through `flatMapGroupsWithState`."
→ Lines 217–262. Show this side-by-side with the new API. Talking points:
- Closure-based, signature is `(key, Iterator[V], GroupState[S]) => Iterator[Out]`
- `state.hasTimedOut` branches the logic for timer-driven eviction
- Two timeout types: `ProcessingTimeTimeout` and `EventTimeTimeout`
- Deprecated in Spark 4 — but lots of production code still uses it

### "Why is `transformWithState` the recommended API now?"
→ Lines 266–280 + the processor class at the bottom. Talking points:
- Object-oriented — cleaner than closures, easier to unit-test
- **Multiple named state variables per key** (not just one big blob)
- **Real collections**: `ValueState`, `ListState`, `MapState`
- **Per-variable TTL** — declarative eviction, not just timer hacks
- **Multiple named timers per key**
- Catches a class of bugs the legacy API allowed (mutation-after-clear, etc.)

### "Where's the shuffle in this job?"
→ Lines 199–211 — the windowed aggregation. Every micro-batch shuffles on `(window, tenant_id, threat_category)`. Talking points:
- `withWatermark("event_time", "2 minutes")` bounds state size
- `OutputMode.Append` waits until the window closes (watermark passes); `Update` emits incremental updates
- On a laptop, `spark.sql.shuffle.partitions=200` (default) is way too many — set to 4

### "When would you use `foreachBatch` vs `foreach`?"
→ Lines 290–330. Crisp answer:
- **foreachBatch**: full DataFrame per micro-batch — use this for almost everything that needs a custom sink (JDBC, REST batch, multi-sink writes)
- **foreach**: per-row, with `open/process/close` lifecycle — use only when you genuinely need per-row I/O (e.g. one HTTP call per event)
- foreachBatch gives you `batchId`, which is the key to **idempotent writes** in non-transactional sinks

### "What does checkpointing actually store?"
- **Source offsets** (which Kafka offsets / which file paths have been consumed)
- **State store data** (RocksDB snapshots + WAL)
- **Commit log** (which batches have been completed)
- **Metadata log** (schema, query progress)
- → On restart, Spark re-derives the next batch from the last committed offset
- Each `writeStream` query needs its OWN checkpoint location — sharing causes corruption

### "What's the RocksDB state store and why use it?"
→ Line 86. Talking points:
- Default state store is HDFSBackedStateStoreProvider — keeps state in JVM heap, doesn't scale beyond a few GB per executor
- RocksDB state store keeps state off-heap, on local disk — handles 100s of GB per executor
- Default in Databricks for a while; in OSS Spark 4.x you opt in via config
- Trade-off: slightly higher per-update latency, much higher capacity ceiling

---

## Common gotchas the interviewer might probe

1. **Same input file dropped twice** — Spark won't reprocess it; the file-source maintains a list of seen files in the checkpoint metadata. Use a new filename to trigger a new micro-batch.
2. **Schema must be explicit in streaming** — schema inference would require reading data, which the streaming planner can't do at plan time.
3. **Output modes are linked to operators** — `Append` requires a watermark on any stateful op; `Complete` only works for aggregations and rewrites the entire result every batch.
4. **One checkpoint per query** — don't share checkpoint dirs between `writeStream` calls; you'll get cryptic offset-log errors.
5. **Watermark only goes forward** — the engine remembers the max watermark seen and doesn't accept lower ones, even on restart.
6. **`isEmpty` inside `foreachBatch` triggers an action** — cache before calling it if you'll also act on the DataFrame.

---

## Cleanup between runs

```bash
rm -rf data/output data/checkpoints
# Keep data/input/events_batch_1.jsonl
# Optionally remove any events_live_*.jsonl you added
```

---

## If something breaks

| Error | Likely cause | Fix |
|---|---|---|
| `java.lang.UnsupportedClassVersionError` | Java < 17 | Install/select Java 17 or 21 |
| `InaccessibleObjectException` | Missing `--add-opens` flags | They're already in build.sbt; ensure `fork := true` |
| `Path does not exist: data/input` | Running from wrong dir | `cd` to project root |
| Same micro-batch runs forever | File source not detecting new file | Use a NEW filename — Spark tracks seen files |
| Stateful operator silently emits nothing | Output mode mismatch | `transformWithState` with sessions needs `Update` mode, not `Append` |
