# Broadcast guide: Spark vs Flink (best practices + bad practices + examples)

Broadcast means different things in Spark and Flink:

- **Spark**: broadcast is mainly a *query optimization* (avoid shuffle) or a way to share a **small, read-only lookup** with executors.
- **Flink**: broadcast is mainly a *control-plane pattern* (distribute **dynamic rules/config updates** to all parallel subtasks via broadcast state).

---

## Spark (Structured APIs)

### When to use broadcast

1. **Broadcast join (most common)**
   - Small dimension table + large fact stream/table
   - Goal: **avoid shuffle** on the big side

2. **Small, read-only lookup used per record**
   - A small rules map / thresholds / normalization table
   - Goal: avoid rebuilding expensive structures per task and avoid remote calls per record

### Best practices

- **Prefer DataFrame/Dataset broadcast joins** over hand-rolled map lookups when it’s a relational join.
- **Keep it small** (typically MBs; avoid 100s of MBs+ unless you know executor memory headroom).
- **Create broadcast once and reuse** (don’t recreate every micro-batch/stage).
- **Avoid complex object graphs** (they serialize slowly; prefer compact primitives/arrays/maps).
- If you refresh it, **destroy/unpersist** the old broadcast to avoid memory leaks.

### Bad practices (what to avoid)

- **Broadcasting large datasets** → executor OOM, slow task start, network pressure.
- **Broadcast inside transformations** (e.g., inside `map`) → repeated broadcasts, memory bloat.
- **Using broadcast as shared mutable state** → broadcast is read-only; mutations don’t sync.
- **Calling S3/DB/config service per record** from executors instead of loading once.

### Spark examples

#### Example 1: Broadcast join (recommended for small dim)

```scala
import org.apache.spark.sql.functions.broadcast

val events = spark.read.parquet("s3a://.../events")      // big
val countries = spark.read.parquet("s3a://.../countries") // small

val out = events.join(broadcast(countries), Seq("countryCode"), "left")
```

#### Example 2: Broadcast a small lookup map (read-only)

```scala
val rules: Map[String, Double] = Map("A" -> 0.1, "B" -> 0.2) // small + static
val bcRules = spark.sparkContext.broadcast(rules)

val scored = input.mapPartitions { it =>
  val local = bcRules.value
  it.map { e =>
    val w = local.getOrElse(e.eventType, 0.0)
    e.copy(score = e.amount * w)
  }
}
```

#### Example 3: Anti-pattern (remote read in `map`)

```scala
val bad = input.map { e =>
  val rules = readRulesFromS3OrDb() // BAD: can run many times across tasks
  applyRules(rules, e)
}
```

Fix: load on driver once, then broadcast (or ship as config/file and cache per executor).

---

## Flink (DataStream API)

### When to use broadcast

1. **Dynamic rules/config updates while the job is running (canonical)**
   - A small “rules stream” (Kafka topic, CDC, config updates) that changes over time
   - Broadcast those updates to all subtasks
   - Store in **broadcast state** and apply to the main data stream

2. **Side-input style enrichment where the side input changes**
   - Similar to “dimension updates”, but delivered as a stream of changes

### Best practices

- Use `BroadcastProcessFunction` / `KeyedBroadcastProcessFunction`.
- Keep broadcast updates **low volume** (broadcast multiplies traffic by parallelism).
- Keep broadcast state **bounded**:
  - implement TTL/eviction if keys can grow
  - prefer incremental updates vs frequent full snapshots
- Add **versioning / timestamps** in rule updates for debuggability and to prevent stale overwrites.
- Expect that large broadcast state increases **checkpoint size** and **recovery time** (plan memory + checkpoint storage accordingly).

### Bad practices (what to avoid)

- **Broadcasting high-throughput streams** → network amplification (× parallelism), backpressure.
- **Unbounded broadcast state** → memory growth, huge checkpoints, slow restores.
- Using broadcast for **static config** that never changes (ship as config/file; load once per subtask).
- Treating broadcast state as a substitute for checkpointing (it still needs checkpoints for recoverability).

### Flink examples

#### Example 1: Dynamic rules via broadcast state (recommended)

```java
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;

// RuleUpdate: (key, ruleValue, version)
MapStateDescriptor<String, Rule> rulesDesc =
    new MapStateDescriptor<>("rules", Types.STRING, Types.POJO(Rule.class));

BroadcastStream<RuleUpdate> rulesBc = rulesStream.broadcast(rulesDesc);

DataStream<Out> out =
    events
        .connect(rulesBc)
        .process(new BroadcastProcessFunction<Event, RuleUpdate, Out>() {
          @Override
          public void processBroadcastElement(
              RuleUpdate upd, Context ctx, Collector<Out> out) throws Exception {
            // write/update rules
            ctx.getBroadcastState(rulesDesc).put(upd.key(), upd.rule());
          }

          @Override
          public void processElement(
              Event e, ReadOnlyContext ctx, Collector<Out> out) throws Exception {
            // read rules for each event
            Rule r = ctx.getBroadcastState(rulesDesc).get(e.type());
            out.collect(apply(r, e));
          }
        });
```

#### Example 2: Anti-pattern (broadcasting a large/high-rate stream)

```text
If you broadcast a stream that’s already large/high-QPS,
you multiply network + state pressure by the job parallelism.
Prefer keying/join patterns, async IO, or partitioned side inputs instead.
```

---

## Quick decision checklist

### Spark

- **Is it a join with a small table?** → use `broadcast(smallDim)` join.
- **Is it a small read-only lookup used per record?** → broadcast a compact map, reuse it, don’t rebuild it.
- **Is it static config used “once per task”?** → don’t broadcast; load once and cache locally.

### Flink

- **Does the metadata change at runtime?** → broadcast state pattern.
- **Is it static?** → ship/configure it; avoid broadcast state.
- **Can the rule keys grow unbounded?** → add TTL/eviction strategy before using broadcast state.

---

## Production references / case studies (with sources)

### Spark (broadcast joins and join planning)

- **Databricks docs: “Optimize join performance” (broadcast joins, join ordering, thresholds)**
  - Good for production checklists: when broadcast helps, how to reason about broadcast thresholds, and common join pitfalls.
  - Source: `https://docs.databricks.com/aws/en/transform/optimize-joins`

- **Databricks blog: Adaptive Query Execution (runtime join strategy changes incl. broadcast)**
  - Production angle: AQE can switch join strategies at runtime when real stats differ from estimates.
  - Source: `https://www.databricks.com/blog/2020/05/29/adaptive-query-execution-speeding-up-spark-sql-at-runtime.html`

- **Netflix (slides): “Productionizing Spark on YARN for ETL at petabyte scale”**
  - Real large-scale Spark ops talk; includes join strategy considerations among broader performance work.
  - Source: `https://www.slideshare.net/slideshow/netflix-productionizing-spark-on-yarn-for-etl-at-petabyte-scale/63029671`

- **waitingforcode: “Broadcasting in Structured Streaming” (stream-static joins + broadcasting behavior)**
  - Practical Structured Streaming details around broadcasting and micro-batch execution.
  - Source: `https://www.waitingforcode.com/apache-spark-structured-streaming/broadcasting-structured-streaming/read`

### Flink (broadcast state and dynamic rules)

- **Apache Flink blog: “A Practical Guide to Broadcast State in Apache Flink”**
  - Canonical pattern write-up: broadcast a rules stream, keep it in broadcast state, apply to main stream.
  - Source: `https://flink.apache.org/2019/06/26/a-practical-guide-to-broadcast-state-in-apache-flink/`

- **Apache Flink docs: “The Broadcast State Pattern”**
  - Reference docs: API choices (`BroadcastProcessFunction` vs `KeyedBroadcastProcessFunction`), fault-tolerance details.
  - Source: `https://nightlies.apache.org/flink/flink-docs-release-1.15/docs/dev/datastream/fault-tolerance/broadcast_state/`

- **Uber engineering blog: “Real-Time Exactly-Once Ad Event Processing with Apache Flink, Kafka, and Pinot”**
  - Production Flink case study (exactly-once streaming at scale). Not broadcast-specific, but useful for “how Flink jobs are run in prod” context.
  - Source: `https://www.uber.com/blog/real-time-exactly-once-ad-event-processing/`

