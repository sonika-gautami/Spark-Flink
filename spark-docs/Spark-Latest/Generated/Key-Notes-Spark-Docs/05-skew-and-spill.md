# 05 — Data Skew & Spill

> Skew handling and spill diagnosis using only Spark 4.1.1 documentation. (Salting and similar manual techniques are *not* in the official Spark docs and are flagged below.)

## What spill is

![Skew before/after](./06-skew-salting.svg)

From **web-ui.html** ("Stage detail"):

> "**Shuffle spill (memory)** is the size of the deserialized form of the shuffled data in memory.
> **Shuffle spill (disk)** is the size of the serialized form of the data on disk."

So spill = data that couldn't fit in execution memory and had to be written to local disk. The same effect surfaces in the SQL tab:

> `spill size` — "number of bytes spilled to disk from memory in the operator" (Sort, HashAggregate)

## Why it happens — the root cause from the docs

From **tuning.html** ("Memory Usage of Reduce Tasks"):

> "Sometimes, you will get an OutOfMemoryError not because your RDDs don't fit in memory, but because the working set of one of your tasks, such as one of the reduce tasks in `groupByKey`, was too large. Spark's shuffle operations (`sortByKey`, `groupByKey`, `reduceByKey`, `join`, etc) build a hash table within each task to perform the grouping, which can often be large. The simplest fix here is to increase the level of parallelism, so that each task's input set is smaller. Spark can efficiently support tasks as short as 200 ms, because it reuses one executor JVM across many tasks and it has a low task launching cost, so you can safely increase the level of parallelism to more than the number of cores in your clusters."

That paragraph is the entire Spark docs' guidance on reduce-side OOM and spill. Translation:
- spill on every task → working set too big → raise `spark.sql.shuffle.partitions` (default 200) or `spark.default.parallelism`
- spill on only a few tasks → those tasks have skewed input → use AQE skew join

## AQE skew join — Spark's first-class skew remedy

From **sql-performance-tuning.html** ("Optimizing Skew Join"):

> "Data skew can severely downgrade the performance of join queries. This feature dynamically handles skew in sort-merge join by splitting (and replicating if needed) skewed tasks into roughly evenly sized tasks. It takes effect when both `spark.sql.adaptive.enabled` and `spark.sql.adaptive.skewJoin.enabled` configurations are enabled."

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.adaptive.skewJoin.enabled` | `true` | "Spark dynamically handles skew in sort-merge join by splitting (and replicating if needed) skewed partitions." (since 3.0) |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | `5.0` | "A partition is considered as skewed if its size is larger than this factor multiplying the median partition size and also larger than `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes`." (since 3.0) |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | `256MB` | "A partition is considered as skewed if its size in bytes is larger than this threshold and also larger than `spark.sql.adaptive.skewJoin.skewedPartitionFactor` multiplying the median partition size. **Ideally, this config should be set larger than `spark.sql.adaptive.advisoryPartitionSizeInBytes`.**" (since 3.0) |
| `spark.sql.adaptive.forceOptimizeSkewedJoin` | `false` | "When true, force enable OptimizeSkewedJoin, which is an adaptive rule to optimize skewed joins to avoid straggler tasks, even if it introduces extra shuffle." (since 3.3) |

So AQE auto-splits a partition only if **both** conditions hold:
1. partition size > 5.0 × median partition size, AND
2. partition size > 256 MB.

If your skewed partition is below 256 MB or your join isn't a sort-merge join, AQE skew join will not act. You will need to either:
- raise parallelism (more, smaller partitions overall), or
- force broadcast for the small side via a `BROADCAST` hint, or
- enable `spark.sql.adaptive.forceOptimizeSkewedJoin = true` (at the cost of extra shuffle).

## AQE also splits skewed partitions in RebalancePartitions

From the same page:

> `spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled` default: **true**. "When true and `spark.sql.adaptive.enabled` is true, Spark will optimize the skewed shuffle partitions in RebalancePartitions and split them to smaller ones according to the target size (specified by `spark.sql.adaptive.advisoryPartitionSizeInBytes`), to avoid data skew." (since 3.2)

The `REBALANCE` hint (sql-performance-tuning.html "Coalesce Hints") triggers this:

```sql
SELECT /*+ REBALANCE */ * FROM t;
SELECT /*+ REBALANCE(3) */ * FROM t;
SELECT /*+ REBALANCE(c) */ * FROM t;
SELECT /*+ REBALANCE(3, c) */ * FROM t;
```

## Avoid groupByKey when reduceByKey works

From **tuning.html**:

> "Spark's shuffle operations (`sortByKey`, `groupByKey`, `reduceByKey`, `join`, etc) build a hash table within each task to perform the grouping, which can often be large."

Because `reduceByKey` combines values on the map side before shuffling, the hash table the reducer builds is smaller and less likely to spill.

From **rdd-programming-guide.html** ("Transformations" table, verbatim):

> `groupByKey([numPartitions])`: "When called on a dataset of (K, V) pairs, returns a dataset of (K, Iterable<V>) pairs. **Note:** If you are grouping in order to perform an aggregation (such as a sum or average) over each key, using `reduceByKey` or `aggregateByKey` will yield much better performance. **Note:** By default, the level of parallelism in the output depends on the number of partitions of the parent RDD. You can pass an optional `numPartitions` argument to set a different number of tasks."

> `reduceByKey(func, [numPartitions])`: "When called on a dataset of (K, V) pairs, returns a dataset of (K, V) pairs where the values for each key are aggregated using the given reduce function `func`, which must be of type (V,V) => V. Like in `groupByKey`, the number of reduce tasks is configurable through an optional second argument."

Same idea in Java/Scala:

```scala
// Bad — every value travels across the shuffle
rdd.groupByKey().mapValues(_.sum)

// Good — partial sums combine on the map side
rdd.reduceByKey(_ + _)
```

## Broadcast the small side (eliminates the shuffle, eliminates the skew)

From **sql-performance-tuning.html**:

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.autoBroadcastJoinThreshold` | `10485760 (10 MB)` | "Configures the maximum size in bytes for a table that will be broadcast to all worker nodes when performing a join. By setting this value to -1, broadcasting can be disabled." (since 1.1) |

Force it via hint (sql-performance-tuning.html "Join Strategy Hints"):

```sql
-- We accept BROADCAST, BROADCASTJOIN and MAPJOIN for broadcast hint
SELECT /*+ BROADCAST(r) */ * FROM src s JOIN records r ON s.key = r.key
```

```scala
spark.table("src").join(spark.table("records").hint("broadcast"), "key").show()
```

```java
spark.table("src").join(spark.table("records").hint("broadcast"), "key").show();
```

## Spill-from-the-docs cheat sheet

| What you see in UI | What it usually means | First fix to try (sourced) |
| --- | --- | --- |
| `Spill (Disk) > 0` on all tasks uniformly | Working set per task too big | Raise `spark.sql.shuffle.partitions` (default 200) — *tuning.html: "The simplest fix here is to increase the level of parallelism, so that each task's input set is smaller."* |
| `Spill (Disk) > 0` on Max task only | Skew on join/groupBy key | AQE skew split — *sql-performance-tuning.html: factor 5.0, threshold 256 MB* |
| Tiny tasks, many of them | Too many post-shuffle partitions | AQE coalesce (default true since 3.2) — *sql-performance-tuning.html* |
| Single huge shuffle read on one task in a stage | Wide transformation produced a hot partition | Either AQE skew split (sort-merge) or force broadcast for the small side (`BROADCAST` hint) |
| Spill keeps happening even after raising partitions | Single key is genuinely huge; AQE skew threshold not met | Consider `spark.sql.adaptive.forceOptimizeSkewedJoin = true` — *sql-performance-tuning.html* |

## Tree aggregation alternative for driver-side OOM

From **rdd-programming-guide.html** ("Transformations" table, verbatim):

> `aggregateByKey(zeroValue)(seqOp, combOp, [numPartitions])`: "When called on a dataset of (K, V) pairs, returns a dataset of (K, U) pairs where the values for each key are aggregated using the given combine functions and a neutral 'zero' value. Allows an aggregated value type that is different than the input value type, while avoiding unnecessary allocations. Like in `groupByKey`, the number of reduce tasks is configurable through an optional second argument."

<div style="background-color: #E3F2FD; border-left: 6px solid #1E88E5; padding: 15px; margin: 10px 0; border-radius: 4px; color: #0D47A1;">
  <strong style="color: #1565C0;">ℹ️ NOTE — what Spark 4.1.1 docs do NOT cover</strong><br>
  <b>Salting</b> as a manual skew-mitigation technique is not in the Spark 4.1.1 docs. The docs treat skew handling as a job for AQE (sort-merge join split) and as a job for the developer choosing the right combinator (reduceByKey / aggregateByKey instead of groupByKey). If you want to implement salting manually, you'll need to consult community sources — none of which are included in this pack per the single-source policy.
</div>

## References

All from `https://spark.apache.org/docs/latest/`:

- `tuning.html` — "Memory Usage of Reduce Tasks" — root-cause quote
- `sql-performance-tuning.html` — full AQE skew join properties; broadcast threshold; coalesce hints
- `web-ui.html` — Shuffle spill (memory)/(disk) definitions
- `rdd-programming-guide.html` — `groupByKey` vs `reduceByKey` note; `aggregateByKey` definition
