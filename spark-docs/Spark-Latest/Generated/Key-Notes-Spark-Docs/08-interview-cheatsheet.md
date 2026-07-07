# 08 — Interview Cheatsheet

> Verified one-liners and defaults. **Every value below is from `https://spark.apache.org/docs/latest/`** (Spark 4.1.1). Page name shown in parentheses after each default.

## Defaults you must know cold

### Driver / executor

| Property | Default | Page |
| --- | --- | --- |
| `spark.driver.cores` | `1` (cluster mode) | configuration.html |
| `spark.driver.memory` | `1g` | configuration.html |
| `spark.driver.maxResultSize` | `1g` | configuration.html |
| `spark.driver.memoryOverheadFactor` | `0.10` (`0.40` for K8s non-JVM) | configuration.html |
| `spark.driver.minMemoryOverhead` | `384m` (since 4.0) | configuration.html |
| `spark.executor.memory` | `1g` | configuration.html |
| `spark.executor.cores` | `1` (YARN); all available (standalone) | configuration.html |
| `spark.executor.memoryOverheadFactor` | `0.10` | configuration.html |
| `spark.executor.minMemoryOverhead` | `384m` (since 4.0) | configuration.html |

### Memory

| Property | Default | Page |
| --- | --- | --- |
| `spark.memory.fraction` | `0.6` | configuration.html / tuning.html |
| `spark.memory.storageFraction` | `0.5` | configuration.html / tuning.html |
| `spark.memory.offHeap.enabled` | `false` | configuration.html |
| `spark.memory.offHeap.size` | `0` | configuration.html |
| Reserved system memory | `300 MiB` (constant) | tuning.html |

### Serialization & compression

| Property | Default | Page |
| --- | --- | --- |
| `spark.serializer` | `JavaSerializer` (Kryo recommended) | configuration.html |
| `spark.kryoserializer.buffer` | `64k` | configuration.html |
| `spark.kryoserializer.buffer.max` | `64m` | configuration.html |
| `spark.io.compression.codec` | `lz4` | configuration.html |
| `spark.rdd.compress` | `false` | configuration.html |
| `spark.shuffle.compress` | `true` | configuration.html |
| `spark.shuffle.spill.compress` | `true` | configuration.html |

### Scheduling / fault tolerance

| Property | Default | Page |
| --- | --- | --- |
| `spark.task.maxFailures` | `4` | configuration.html |
| `spark.stage.maxConsecutiveAttempts` | `4` | configuration.html |
| `spark.executor.maxNumFailures` | `numExecutors * 2, min 3` (since 3.5) | configuration.html |
| `spark.speculation` | `false` | configuration.html |
| `spark.speculation.multiplier` | `3` | configuration.html |
| `spark.speculation.quantile` | `0.9` | configuration.html |
| `spark.locality.wait` | `3s` | configuration.html |

### Shuffle

| Property | Default | Page |
| --- | --- | --- |
| `spark.shuffle.service.enabled` | `false` | configuration.html |
| `spark.shuffle.service.port` | `7337` | configuration.html |
| `spark.reducer.maxSizeInFlight` | `48m` | configuration.html |
| `spark.shuffle.file.buffer` | `32k` | configuration.html |
| `spark.shuffle.io.maxRetries` | `3` | configuration.html |
| `spark.shuffle.io.retryWait` | `5s` | configuration.html |
| `spark.shuffle.checksum.enabled` | `true` (since 3.2) | configuration.html |
| `spark.shuffle.sort.bypassMergeThreshold` | `200` | configuration.html |

### Dynamic allocation

| Property | Default | Page |
| --- | --- | --- |
| `spark.dynamicAllocation.enabled` | `false` | configuration.html |
| `spark.dynamicAllocation.minExecutors` | `0` | configuration.html |
| `spark.dynamicAllocation.maxExecutors` | `infinity` | configuration.html |
| `spark.dynamicAllocation.executorIdleTimeout` | `60s` | configuration.html |
| `spark.dynamicAllocation.cachedExecutorIdleTimeout` | `infinity` | configuration.html |
| `spark.dynamicAllocation.schedulerBacklogTimeout` | `1s` | configuration.html |
| `spark.dynamicAllocation.shuffleTracking.enabled` | `true` (since 3.0) | configuration.html |

### SQL — partitions and joins

| Property | Default | Page |
| --- | --- | --- |
| `spark.sql.shuffle.partitions` | `200` | sql-performance-tuning.html |
| `spark.sql.files.maxPartitionBytes` | `134217728 (128 MB)` | sql-performance-tuning.html |
| `spark.sql.files.openCostInBytes` | `4194304 (4 MB)` | sql-performance-tuning.html |
| `spark.sql.autoBroadcastJoinThreshold` | `10485760 (10 MB)` | sql-performance-tuning.html |
| `spark.sql.broadcastTimeout` | `300` (seconds) | sql-performance-tuning.html |

### SQL — AQE (default on since 3.2)

| Property | Default | Page |
| --- | --- | --- |
| `spark.sql.adaptive.enabled` | `true` | sql-performance-tuning.html |
| `spark.sql.adaptive.coalescePartitions.enabled` | `true` | sql-performance-tuning.html |
| `spark.sql.adaptive.coalescePartitions.parallelismFirst` | `true` | sql-performance-tuning.html |
| `spark.sql.adaptive.coalescePartitions.minPartitionSize` | `1MB` | sql-performance-tuning.html |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | `64 MB` | sql-performance-tuning.html |
| `spark.sql.adaptive.skewJoin.enabled` | `true` | sql-performance-tuning.html |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | `5.0` | sql-performance-tuning.html |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | `256MB` | sql-performance-tuning.html |
| `spark.sql.adaptive.localShuffleReader.enabled` | `true` | sql-performance-tuning.html |
| `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold` | `0` | sql-performance-tuning.html |
| `spark.sql.adaptive.forceOptimizeSkewedJoin` | `false` | sql-performance-tuning.html |

### Caching

| Property | Default | Page |
| --- | --- | --- |
| `spark.sql.inMemoryColumnarStorage.compressed` | `true` | sql-performance-tuning.html |
| `spark.sql.inMemoryColumnarStorage.batchSize` | `10000` | sql-performance-tuning.html |
| `spark.sql.defaultCacheStorageLevel` | `MEMORY_AND_DISK` (since 4.0) | configuration.html |

### UI / logging

| Property | Default | Page |
| --- | --- | --- |
| `spark.ui.port` | `4040` | configuration.html |
| `spark.eventLog.enabled` | `false` | configuration.html |
| `spark.eventLog.rolling.enabled` | `true` (since 3.0) | configuration.html |
| `spark.eventLog.rolling.maxFileSize` | `128m` | configuration.html |

## Formulas to memorize

```
JVM Heap            = spark.executor.memory                              # default 1g
Reserved            = 300 MiB (constant)                                 # tuning.html
User Memory         ≈ (Heap − 300 MiB) × (1 − spark.memory.fraction)     # default 40%
M (Spark Memory)    = (Heap − 300 MiB) × spark.memory.fraction           # default 60%
R (Storage immune)  = M × spark.memory.storageFraction                   # default 50% of M

Overhead            = max(spark.executor.minMemoryOverhead,
                          executor.memory × spark.executor.memoryOverheadFactor)
                    = max(384m, 0.10 × executor.memory)                  # configuration.html

Container request   = executor.memory + executor.memoryOverhead 
                      + memory.offHeap.size + executor.pyspark.memory    # configuration.html
```

## Common interview questions — answers grounded in Spark 4.1.1 docs

### Q1 — How should I size hardware for a Spark cluster?

Use the four bullets from **hardware-provisioning.html**:

> "4-8 disks per node, configured without RAID … In Linux, mount the disks with the noatime option … In Spark, configure the `spark.local.dir` variable to be a comma-separated list of the local disks."

> "Spark can run well with anywhere from 8 GiB to hundreds of gigabytes of memory per machine … allocate only at most 75% of the memory for Spark."

> "Using a 10 Gigabit or higher network is the best way to make these applications faster. This is especially true for 'distributed reduce' applications such as group-bys, reduce-bys, and SQL joins."

> "You should likely provision at least 8-16 cores per machine."

And for big-RAM boxes:

> "The Java VM does not always behave well with more than 200 GiB of RAM. If you purchase machines with more RAM than this, you can launch multiple executors in a single node."

### Q2 — What is a shuffle and when does it happen?

From **web-ui.html**:

> "Shuffle write: Bytes and records written to disk in order to be read by a shuffle in a future stage."

From **rdd-programming-guide.html** (`groupByKey`, `reduceByKey` table) and **tuning.html** ("Memory Usage of Reduce Tasks"): wide transformations — `groupByKey`, `reduceByKey`, `sortByKey`, `join` — all "build a hash table within each task" and trigger shuffle.

### Q3 — `groupByKey` vs `reduceByKey`?

From **rdd-programming-guide.html** (`groupByKey` Note):

> "If you are grouping in order to perform an aggregation (such as a sum or average) over each key, using `reduceByKey` or `aggregateByKey` will yield much better performance."

### Q4 — When does Spark broadcast a join automatically?

From **sql-performance-tuning.html**:

> `spark.sql.autoBroadcastJoinThreshold` default: 10 MB. "Configures the maximum size in bytes for a table that will be broadcast to all worker nodes when performing a join. By setting this value to -1, broadcasting can be disabled."

AQE may also convert at runtime — from the same page:

> "AQE converts sort-merge join to broadcast hash join when the runtime statistics of any join side are smaller than the adaptive broadcast hash join threshold."

### Q5 — How does AQE handle skew?

From **sql-performance-tuning.html**:

> "A partition is considered as skewed if its size is larger than this factor multiplying the median partition size and also larger than `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes`."

So **both** conditions must hold: size > 5.0 × median **and** size > 256 MB. AQE then "splits (and replicating if needed) skewed partitions" — only for sort-merge joins.

### Q6 — My job spills to disk. What do I do?

From **tuning.html** ("Memory Usage of Reduce Tasks"):

> "The simplest fix here is to increase the level of parallelism, so that each task's input set is smaller. Spark can efficiently support tasks as short as 200 ms, because it reuses one executor JVM across many tasks and it has a low task launching cost, so you can safely increase the level of parallelism to more than the number of cores in your clusters."

### Q7 — Driver OOM on `collect()`?

From **configuration.html**:

> `spark.driver.maxResultSize` default: `1g`. "Jobs will be aborted if the total size is above this limit. Having a high limit may cause out-of-memory errors in driver (depends on `spark.driver.memory` and memory overhead of objects in JVM)."

### Q8 — How does Spark recover from a lost executor?

From **configuration.html**:
1. Task retry: `spark.task.maxFailures = 4` (so up to 3 retries).
2. Shuffle data survives the executor if external shuffle service is enabled: `spark.shuffle.service.enabled` — *"This service preserves the shuffle files written by executors e.g. so that executors can be safely removed, or so that shuffle fetches can continue in the event of executor failure."*

### Q9 — When should I cache?

From **sql-performance-tuning.html**:

> "Spark SQL can cache tables using an in-memory columnar format by calling `spark.catalog.cacheTable("tableName")` or `dataFrame.cache()`. Then Spark SQL will scan only required columns and will automatically tune compression to minimize memory usage and GC pressure."

Default storage level: `MEMORY_AND_DISK` (since Spark 4.0, configuration.html).

For RDDs in tight-memory situations, from **tuning.html**:

> "We highly recommend using Kryo if you want to cache data in serialized form, as it leads to much smaller sizes than Java serialization."

### Q10 — Driver vs executor — what runs where?

From **cluster-overview.html** glossary:

| Driver | Executor |
| --- | --- |
| *"The process running the main() function of the application and creating the SparkContext"* | *"A process launched for an application on a worker node, that runs tasks and keeps data in memory or disk storage across them."* |
| Schedules its own tasks | Runs tasks in multiple threads |
| Must be network addressable from worker nodes | Stays up for the duration of the whole application |
| Should be on the same LAN as the workers | Each application has its own executors |

## Quick recall — Spark 4.1.1 facts that are easy to lose

- Reserved system memory is **300 MiB** (tuning.html).
- `spark.memory.fraction` default = **0.6**; `spark.memory.storageFraction` default = **0.5** (tuning.html).
- Overhead factor changed to **0.10** in Spark 3.3 (was 0.10 already on later releases; the `memoryOverheadFactor` knob was introduced in 3.3.0 per configuration.html).
- `minMemoryOverhead = 384m` (since **4.0**).
- AQE default-on since Spark **3.2** (sql-performance-tuning.html).
- JDK 17 + G1GC default since Spark **4.0** (tuning.html).
- Reserved partition size advisory under AQE: **64 MB** (sql-performance-tuning.html).
- Skew threshold: **5.0 × median AND > 256 MB** (sql-performance-tuning.html).
- Autobroadcast threshold: **10 MB** (sql-performance-tuning.html).
- Default `spark.sql.shuffle.partitions` = **200** (sql-performance-tuning.html).
- Default file partition cap: **128 MB** (sql-performance-tuning.html).
- `spark.task.maxFailures` = **4** → up to **3 retries** (configuration.html).
- Spark UI port: **4040** (configuration.html).

## References

All from `https://spark.apache.org/docs/latest/`:

- `cluster-overview.html` — glossary, driver/executor responsibilities
- `tuning.html` — memory model defaults, 2-3 tasks per core, reduce-task OOM
- `hardware-provisioning.html` — hardware sizing recommendations
- `configuration.html` — every default in the cheatsheet
- `sql-performance-tuning.html` — AQE properties table, broadcast threshold, caching defaults
- `web-ui.html` — shuffle metric definitions
- `rdd-programming-guide.html` — groupByKey vs reduceByKey note
