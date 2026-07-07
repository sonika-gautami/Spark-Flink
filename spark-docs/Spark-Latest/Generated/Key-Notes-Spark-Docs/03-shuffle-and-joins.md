# 03 — Shuffle, Joins & Adaptive Query Execution

> All content from Spark 4.1.1 documentation only.

## What shuffle is

![Shuffle mechanics](./04-shuffle.svg)

### Shuffle metrics — what the docs name them

From **web-ui.html** ("Stage detail"):

> "- Input: Bytes read from storage in this stage
> - Output: Bytes written in storage in this stage
> - Shuffle read: Total shuffle bytes and records read, includes both data read locally and data read from remote executors
> - Shuffle write: Bytes and records written to disk in order to be read by a shuffle in a future stage"

> "- **Shuffle Read Size / Records**. Total shuffle bytes read, includes both data read locally and data read from remote executors.
> - **Shuffle Read Fetch Wait Time** is the time that tasks spent blocked waiting for shuffle data to be read from remote machines.
> - **Shuffle Remote Reads** is the total shuffle bytes read from remote executors.
> - **Shuffle Write Time** is the time that tasks spent writing shuffle data.
> - **Shuffle spill (memory)** is the size of the deserialized form of the shuffled data in memory.
> - **Shuffle spill (disk)** is the size of the serialized form of the data on disk."

### Where shuffle files live

From **configuration.html**:

> `spark.local.dir` default: **`/tmp`**. "Directory to use for 'scratch' space in Spark, including map output files and RDDs that get stored on disk. This should be on a fast, local disk in your system. It can also be a comma-separated list of multiple directories on different disks. *Note:* This will be overridden by SPARK_LOCAL_DIRS (Standalone) or LOCAL_DIRS (YARN) environment variables set by the cluster manager."

### External Shuffle Service

From **configuration.html** ("Shuffle Behavior"):

> `spark.shuffle.service.enabled` default: **false**. "Enables the external shuffle service. This service preserves the shuffle files written by executors e.g. so that executors can be safely removed, or so that shuffle fetches can continue in the event of executor failure. The external shuffle service must be set up in order to enable it."

> `spark.shuffle.service.port` default: **7337**.

### Shuffle behavior defaults (verbatim from configuration.html)

| Property | Default | Verbatim meaning |
| --- | --- | --- |
| `spark.reducer.maxSizeInFlight` | `48m` | "Maximum size of map outputs to fetch simultaneously from each reduce task, in MiB unless otherwise specified. Since each output requires us to create a buffer to receive it, this represents a fixed memory overhead per reduce task, so keep it small unless you have a large amount of memory." |
| `spark.shuffle.compress` | `true` | "Whether to compress map output files. Generally a good idea. Compression will use `spark.io.compression.codec`." |
| `spark.shuffle.spill.compress` | `true` | "Whether to compress data spilled during shuffles." |
| `spark.shuffle.file.buffer` | `32k` | "Size of the in-memory buffer for each shuffle file output stream, in KiB unless otherwise specified. These buffers reduce the number of disk seeks and system calls made in creating intermediate shuffle files." |
| `spark.shuffle.io.maxRetries` | `3` | "(Netty only) Fetches that fail due to IO-related exceptions are automatically retried if this is set to a non-zero value. This retry logic helps stabilize large shuffles in the face of long GC pauses or transient network connectivity issues." |
| `spark.shuffle.io.retryWait` | `5s` | "(Netty only) How long to wait between retries of fetches. The maximum delay caused by retrying is 15 seconds by default, calculated as `maxRetries * retryWait`." |
| `spark.io.compression.codec` | `lz4` | "The codec used to compress internal data such as RDD partitions, event log, broadcast variables and shuffle outputs. By default, Spark provides four codecs: `lz4`, `lzf`, `snappy`, and `zstd`." |
| `spark.shuffle.sort.bypassMergeThreshold` | `200` | "(Advanced) In the sort-based shuffle manager, avoid merge-sorting data if there is no map-side aggregation and there are at most this many reduce partitions." |
| `spark.shuffle.checksum.enabled` | `true` (since 3.2) | "Whether to calculate the checksum of shuffle data. If enabled, Spark will calculate the checksum values for each partition data within the map output file and store the values in a checksum file on the disk. When there's shuffle data corruption detected, Spark will try to diagnose the cause (e.g., network issue, disk issue, etc.) of the corruption by using the checksum file." |

## Join strategies

### Automatic broadcast threshold

From **sql-performance-tuning.html** ("Automatically Broadcasting Joins"):

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.autoBroadcastJoinThreshold` | `10485760 (10 MB)` | "Configures the maximum size in bytes for a table that will be broadcast to all worker nodes when performing a join. By setting this value to -1, broadcasting can be disabled." (since 1.1) |
| `spark.sql.broadcastTimeout` | `300` (seconds) | "Timeout in seconds for the broadcast wait time in broadcast joins" (since 1.3) |

### Join strategy hints

From **sql-performance-tuning.html** ("Join Strategy Hints"):

> "The join strategy hints, namely `BROADCAST`, `MERGE`, `SHUFFLE_HASH` and `SHUFFLE_REPLICATE_NL`, instruct Spark to use the hinted strategy on each specified relation when joining them with another relation. For example, when the `BROADCAST` hint is used on table 't1', broadcast join (either broadcast hash join or broadcast nested loop join depending on whether there is any equi-join key) with 't1' as the build side will be prioritized by Spark even if the size of table 't1' suggested by the statistics is above the configuration `spark.sql.autoBroadcastJoinThreshold`."

> "When different join strategy hints are specified on both sides of a join, Spark prioritizes the `BROADCAST` hint over the `MERGE` hint over the `SHUFFLE_HASH` hint over the `SHUFFLE_REPLICATE_NL` hint. When both sides are specified with the `BROADCAST` hint or the `SHUFFLE_HASH` hint, Spark will pick the build side based on the join type and the sizes of the relations."

> "Note that there is no guarantee that Spark will choose the join strategy specified in the hint since a specific strategy may not support all join types."

Hint syntax verbatim from the same page:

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

## Adaptive Query Execution (AQE)

![AQE flow](./07-aqe-flow.svg)

### Definition

From **sql-performance-tuning.html** ("Adaptive Query Execution"):

> "Adaptive Query Execution (AQE) is an optimization technique in Spark SQL that makes use of the runtime statistics to choose the most efficient query execution plan, which is enabled by default since Apache Spark 3.2.0. Spark SQL can turn on and off AQE by `spark.sql.adaptive.enabled` as an umbrella configuration."

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.adaptive.enabled` | `true` | "When true, enable adaptive query execution, which re-optimizes the query plan in the middle of query execution, based on accurate runtime statistics." (since 1.6, default true since 3.2) |

### (1) Coalescing post-shuffle partitions

From **sql-performance-tuning.html**:

> "This feature coalesces the post shuffle partitions based on the map output statistics when both `spark.sql.adaptive.enabled` and `spark.sql.adaptive.coalescePartitions.enabled` configurations are true. This feature simplifies the tuning of shuffle partition number when running queries. You do not need to set a proper shuffle partition number to fit your dataset. Spark can pick the proper shuffle partition number at runtime once you set a large enough initial number of shuffle partitions via `spark.sql.adaptive.coalescePartitions.initialPartitionNum` configuration."

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.adaptive.coalescePartitions.enabled` | `true` | "Spark will coalesce contiguous shuffle partitions according to the target size (specified by `spark.sql.adaptive.advisoryPartitionSizeInBytes`), to avoid too many small tasks." (since 3.0) |
| `spark.sql.adaptive.coalescePartitions.parallelismFirst` | `true` | "When true, Spark ignores the target size specified by `spark.sql.adaptive.advisoryPartitionSizeInBytes` (default 64MB) when coalescing contiguous shuffle partitions, and only respect the minimum partition size specified by `spark.sql.adaptive.coalescePartitions.minPartitionSize` (default 1MB), to maximize the parallelism. This is to avoid performance regressions when enabling adaptive query execution. **It's recommended to set this config to false on a busy cluster to make resource utilization more efficient (not many small tasks).**" (since 3.2) |
| `spark.sql.adaptive.coalescePartitions.minPartitionSize` | `1MB` | "The minimum size of shuffle partitions after coalescing." (since 3.2) |
| `spark.sql.adaptive.coalescePartitions.initialPartitionNum` | (none — defaults to `spark.sql.shuffle.partitions`, i.e. 200) | "The initial number of shuffle partitions before coalescing." (since 3.0) |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | `64 MB` | "The advisory size in bytes of the shuffle partition during adaptive optimization. It takes effect when Spark coalesces small shuffle partitions or splits skewed shuffle partition." (since 3.0) |

### (2) Splitting skewed shuffle partitions (RebalancePartitions)

From the same page:

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled` | `true` | "Spark will optimize the skewed shuffle partitions in RebalancePartitions and split them to smaller ones according to the target size (specified by `spark.sql.adaptive.advisoryPartitionSizeInBytes`), to avoid data skew." (since 3.2) |
| `spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor` | `0.2` | "A partition will be merged during splitting if its size is small than this factor multiply `spark.sql.adaptive.advisoryPartitionSizeInBytes`." (since 3.3) |

### (3) Converting sort-merge join to broadcast hash join

From the same page:

> "AQE converts sort-merge join to broadcast hash join when the runtime statistics of any join side are smaller than the adaptive broadcast hash join threshold. This is not as efficient as planning a broadcast hash join in the first place, but it's better than continuing the sort-merge join, as we can avoid sorting both join sides and read shuffle files locally to save network traffic (provided `spark.sql.adaptive.localShuffleReader.enabled` is true)."

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.adaptive.autoBroadcastJoinThreshold` | (none — defaults to `spark.sql.autoBroadcastJoinThreshold`, i.e. 10 MB) | (since 3.2) |
| `spark.sql.adaptive.localShuffleReader.enabled` | `true` | (since 3.0) |

### (4) Converting sort-merge join to shuffled hash join

> "AQE converts sort-merge join to shuffled hash join when all post shuffle partitions are smaller than the threshold configured in `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold`."

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold` | `0` (i.e. disabled) | "Configures the maximum size in bytes per partition that can be allowed to build local hash map." (since 3.2) |

### (5) Optimizing skew join

> "Data skew can severely downgrade the performance of join queries. This feature dynamically handles skew in sort-merge join by splitting (and replicating if needed) skewed tasks into roughly evenly sized tasks. It takes effect when both `spark.sql.adaptive.enabled` and `spark.sql.adaptive.skewJoin.enabled` configurations are enabled."

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.adaptive.skewJoin.enabled` | `true` | "Spark dynamically handles skew in sort-merge join by splitting (and replicating if needed) skewed partitions." (since 3.0) |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | `5.0` | "A partition is considered as skewed if its size is larger than this factor multiplying the median partition size and also larger than `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes`." (since 3.0) |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | `256MB` | "A partition is considered as skewed if its size in bytes is larger than this threshold and also larger than `spark.sql.adaptive.skewJoin.skewedPartitionFactor` multiplying the median partition size. **Ideally, this config should be set larger than `spark.sql.adaptive.advisoryPartitionSizeInBytes`.**" (since 3.0) |
| `spark.sql.adaptive.forceOptimizeSkewedJoin` | `false` | "When true, force enable OptimizeSkewedJoin, which is an adaptive rule to optimize skewed joins to avoid straggler tasks, even if it introduces extra shuffle." (since 3.3) |

## Statistics — what AQE replaces

From **sql-performance-tuning.html** ("Leveraging Statistics"):

> "Apache Spark's ability to choose the best execution plan among many possible options is determined in part by its estimates of how many rows will be output by every node in the execution plan (read, filter, join, etc.). Those estimates in turn are based on statistics that are made available to Spark in one of several ways:
> - **Data source**: Statistics that Spark reads directly from the underlying data source, like the counts and min/max values in the metadata of Parquet files. These statistics are maintained by the underlying data source.
> - **Catalog**: Statistics that Spark reads from the catalog, like the Hive Metastore. These statistics are collected or updated whenever you run `ANALYZE TABLE`.
> - **Runtime**: Statistics that Spark computes itself as a query is running. This is part of the adaptive query execution framework."

> "Missing or inaccurate statistics will hinder Spark's ability to select an optimal plan, and may lead to poor query performance. It's helpful then to inspect the statistics available to Spark and the estimates it makes during query planning and execution."

> "- **Data object statistics**: You can inspect the statistics on a table or column with `DESCRIBE EXTENDED`.
> - **Query plan estimates**: You can inspect Spark's cost estimates in the optimized query plan via `EXPLAIN COST` or `DataFrame.explain(mode='cost')`.
> - **Runtime statistics**: You can inspect these statistics in the SQL UI under the 'Details' section as a query is running. Look for `Statistics(..., isRuntime=true)` in the plan."

## Storage Partition Join (zero-shuffle joins)

From **sql-performance-tuning.html** ("Storage Partition Join"):

> "Storage Partition Join (SPJ) is an optimization technique in Spark SQL that makes use the existing storage layout to avoid the shuffle phase. This is a generalization of the concept of Bucket Joins, which is only applicable for bucketed tables, to tables partitioned by functions registered in FunctionCatalog. Storage Partition Joins are currently supported for compatible V2 DataSources."

| Property | Default | Since |
| --- | --- | --- |
| `spark.sql.sources.v2.bucketing.enabled` | `true` | 3.3.0 |
| `spark.sql.sources.v2.bucketing.pushPartValues.enabled` | `true` | 3.4.0 |
| `spark.sql.requireAllClusterKeysForCoPartition` | `true` | 3.4.0 |
| `spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled` | `false` | 3.4.0 |
| `spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys.enabled` | `false` | 4.0.0 |
| `spark.sql.sources.v2.bucketing.allowCompatibleTransforms.enabled` | `false` | 4.0.0 |
| `spark.sql.sources.v2.bucketing.shuffle.enabled` | `false` | 4.0.0 |

> "If Storage Partition Join is performed, the query plan will not contain Exchange nodes prior to the join."

Worked example verbatim from the same page (Iceberg):

```sql
CREATE TABLE prod.db.target (id INT, salary INT, dep STRING)
USING iceberg
PARTITIONED BY (dep, bucket(8, id))

CREATE TABLE prod.db.source (id INT, salary INT, dep STRING)
USING iceberg
PARTITIONED BY (dep, bucket(8, id))

EXPLAIN SELECT * FROM target t INNER JOIN source s
ON t.dep = s.dep AND t.id = s.id

-- Plan without Storage Partition Join
== Physical Plan ==
* Project (12)
+- * SortMergeJoin Inner (11)
   :- * Sort (5)
   :  +- Exchange (4) // DATA SHUFFLE
   :     +- * Filter (3)
   :        +- * ColumnarToRow (2)
   :           +- BatchScan (1)
   +- * Sort (10)
      +- Exchange (9) // DATA SHUFFLE
         +- * Filter (8)
            +- * ColumnarToRow (7)
               +- BatchScan (6)

SET 'spark.sql.sources.v2.bucketing.enabled' 'true'
SET 'spark.sql.iceberg.planning.preserve-data-grouping' 'true'
SET 'spark.sql.sources.v2.bucketing.pushPartValues.enabled' 'true'
SET 'spark.sql.requireAllClusterKeysForCoPartition' 'false'
SET 'spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled' 'true'

-- Plan with Storage Partition Join
== Physical Plan ==
* Project (10)
+- * SortMergeJoin Inner (9)
   :- * Sort (4)
   :  +- * Filter (3)
   :     +- * ColumnarToRow (2)
   :        +- BatchScan (1)
   +- * Sort (8)
      +- * Filter (7)
         +- * ColumnarToRow (6)
            +- BatchScan (5)
```

## Coalesce / Repartition / Rebalance hints

From **sql-performance-tuning.html** ("Coalesce Hints"):

> "Coalesce hints allow Spark SQL users to control the number of output files just like `coalesce`, `repartition` and `repartitionByRange` in the Dataset API, they can be used for performance tuning and reducing the number of output files. The 'COALESCE' hint only has a partition number as a parameter. The 'REPARTITION' hint has a partition number, columns, or both/neither of them as parameters. The 'REPARTITION_BY_RANGE' hint must have column names and a partition number is optional. The 'REBALANCE' hint has an initial partition number, columns, or both/neither of them as parameters."

```sql
SELECT /*+ COALESCE(3) */ * FROM t;
SELECT /*+ REPARTITION(3) */ * FROM t;
SELECT /*+ REPARTITION(c) */ * FROM t;
SELECT /*+ REPARTITION(3, c) */ * FROM t;
SELECT /*+ REPARTITION */ * FROM t;
SELECT /*+ REPARTITION_BY_RANGE(c) */ * FROM t;
SELECT /*+ REPARTITION_BY_RANGE(3, c) */ * FROM t;
SELECT /*+ REBALANCE */ * FROM t;
SELECT /*+ REBALANCE(3) */ * FROM t;
SELECT /*+ REBALANCE(c) */ * FROM t;
SELECT /*+ REBALANCE(3, c) */ * FROM t;
```

## Push-based shuffle (Spark 3.2+)

From **configuration.html** (table of contents):

> "Push-based shuffle overview
> - External Shuffle service(server) side configuration options
> - Client side configuration options"

<div style="background-color: #E3F2FD; border-left: 6px solid #1E88E5; padding: 15px; margin: 10px 0; border-radius: 4px; color: #0D47A1;">
  <strong style="color: #1565C0;">ℹ️ NOTE</strong><br>
  The push-based shuffle section is referenced in <code>configuration.html</code>'s table of contents but the full body of that section was not in the snippets I retrieved. If you need to discuss push-based shuffle settings, refer directly to the "Push-based shuffle overview" section at <a href="https://spark.apache.org/docs/latest/configuration.html#push-based-shuffle-overview">configuration.html#push-based-shuffle-overview</a>.
</div>

## References

All from `https://spark.apache.org/docs/latest/`:

- `web-ui.html` — Shuffle Read / Shuffle Write / Shuffle spill definitions
- `configuration.html` — Shuffle Behavior defaults table; ESS; push-based shuffle TOC
- `sql-performance-tuning.html` — autoBroadcastJoinThreshold, full AQE properties table, Storage Partition Join with Iceberg example, Coalesce Hints
