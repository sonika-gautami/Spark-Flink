Spark has **5 join strategies**, selected by the Catalyst optimizer following a strict priority order. Here's a breakdown of each.

![img.png](Join-Strategies.png)

---

## 1. Broadcast Hash Join (BHJ)

The fastest strategy. The smaller dataset is broadcasted to all nodes in the cluster, and then each node joins the broadcasted dataset with partitions of the larger dataset locally. Zero shuffle on the large side.

**Trigger condition:** Pick BHJ if one side is small enough to broadcast, and the join type is supported. If both sides are small, choose the smaller side (based on stats) to broadcast.

**Config:**
```scala
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10mb") // default
```

**Explicit hint:**
```scala
largeDF.join(broadcast(smallDF), "key")
// or
df1.join(df2.hint("BROADCAST"), "id")
```

When the `BROADCAST` hint is used on a table, broadcast join (either BHJ or BNLJ depending on whether there is any equi-join key) will be prioritized by Spark even if the size of the table suggested by the statistics is above `autoBroadcastJoinThreshold`.

**AQE upgrade:** AQE converts sort-merge join to broadcast hash join when the runtime statistics of any join side are smaller than the adaptive broadcast hash join threshold.

---

## 2. Shuffle Hash Join (SHJ)

Spark shuffles both tables, then builds a hash table for one side and probes with the other. Still involves a shuffle, but avoids the sort step.

**Trigger condition:** Pick SHJ if one side is small enough to build a local hash map, and is much smaller than the other side, and `spark.sql.join.preferSortMergeJoin` is false.

**Config:**
```scala
spark.conf.set("spark.sql.join.preferSortMergeJoin", "false")
```

**Risk:** Risk of OOM if the hashed side is too large.

**AQE upgrade:** AQE converts sort-merge join to shuffled hash join when all post-shuffle partitions are smaller than the threshold configured in `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold`.

---

## 3. Sort Merge Join (SMJ)

Sort Merge Join occurs in three steps — shuffle: data from both tables is partitioned based on the join key; sort: data within each partition is sorted; merge: sorted partitions are scanned together to find matches.

This is Spark's default strategy for large data and supports all join types. It's robust (can spill to disk if needed) but involves heavy network and CPU overhead for sorting.

**Trigger condition:** Pick sort merge join if the join keys are sortable.

**Complexity:** O(n log n) due to the sort phase.

**Config:**
```scala
spark.conf.set("spark.sql.shuffle.partitions", "200") // tune for your data size
```

---

## 4. Cartesian Product Join

A cross join producing every row combination. Pick cartesian product if the join type is inner-like. This is the fallback when join keys are not sortable and the join is inner/cross.

**Complexity:** O(n × m) — extremely expensive at scale.

```scala
df1.crossJoin(df2)
// or hint:
df1.join(df2.hint("SHUFFLE_REPLICATE_NL"), "id")
```

---

## 5. Broadcast Nested Loop Join (BNLJ)

Pick broadcast nested loop join as the final solution. It may OOM but there is no other choice. This is the catch-all for non-equi joins (e.g., `df1("a") > df2("b")`) and unsupported join types where none of the above apply.

The smaller dataset is broadcasted to each executor that has the bigger dataset partition. Then a nested loop scans every pair — O(n × m) per partition.

---

## Strategy selection priority (from `SparkStrategies.scala`)

For equi-joins, Spark checks hints in this order: (1) broadcast hint, (2) sort merge hint, (3) shuffle hash hint, (4) shuffle replicate NL hint. If no hint applies, it falls back to rules: BHJ if one side is small → SHJ if one side fits local hash map and preferSortMergeJoin is false → SMJ if keys are sortable → Cartesian if inner-like → BNLJ as last resort.

When different join strategy hints are specified on both sides of a join, Spark prioritizes the `BROADCAST` hint over the `MERGE` hint over the `SHUFFLE_HASH` hint over the `SHUFFLE_REPLICATE_NL` hint.

---

## Quick comparison

| Strategy | Shuffle | Sort | Equi-join required | Best for |
|---|---|---|---|---|
| BHJ | One side only (broadcast) | No | Yes | Small + large |
| SHJ | Both sides | No | Yes | Medium + large |
| SMJ | Both sides | Yes | Yes | Large + large (default) |
| Cartesian | Replicated | No | No | Cross joins, inner only |
| BNLJ | One side (broadcast) | No | No | Non-equi, last resort |

---

## AQE (Adaptive Query Execution) — Spark 3+

Normally Spark generates a static execution plan at query compile time. AQE allows Spark to re-optimize execution plans dynamically as stages complete and new statistics are available.

Key AQE join optimizations:
- SMJ → BHJ at runtime if one side shrinks below the broadcast threshold
- SMJ → SHJ if all shuffle partitions fit in memory
- AQE detects skewed partitions during shuffle and splits them into two or more partitions, and also multiplies the other side of a join for the same key partition — this handles skew in SMJ without manual salting

**Enable AQE (default on in Spark 3.2+):**
```scala
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```

Click any strategy box in the diagram above to drill deeper into that join type.