# Spark / Databricks Performance — Key Takeaways
> Source: [unraveldata.com](https://www.unraveldata.com) · Articles published Oct–Nov 2025

![Topic Map](spark_perf_topic_map.svg)

---

## References

| # | Title | URL | Published |
|---|-------|-----|-----------|
| S1 | Resolving Databricks Driver Bottlenecks for Faster Spark Jobs | https://www.unraveldata.com/resources/databricks-driver-bottlenecks-faster-spark-jobs/ | Oct 21, 2025 |
| S2 | Databricks I/O Performance Tuning for Faster Query Execution | https://www.unraveldata.com/resources/databricks-io-performance-tuning-faster-query-execution/ | Oct 12, 2025 |
| S3 | Optimizing Databricks Slow Joins Through Join Type Choice | https://www.unraveldata.com/resources/databricks-slow-joins-join-type-optimization | Oct 17, 2025 |
| S4 | Preventing Databricks Executor Out of Memory Failures at Scale | https://www.unraveldata.com/resources/preventing-databricks-executor-out-of-memory-failures-at-scale/ | Oct 29, 2025 |
| S5 | 5 Data Skew Signals Databricks Teams Miss Every Day | https://www.unraveldata.com/resources/databricks-data-skew-5-detection-signals-teams-miss-daily/ | Oct 29, 2025 |
| S6 | Databricks Optimization Techniques That Deliver Biggest Performance Gains | https://www.unraveldata.com/insights/databricks-optimization-techniques/ | Aug 13, 2025 |

---

## 1. Driver Architecture & Bottlenecks `[S1]`

**What the driver does (exact source):**
> "The driver orchestrates distributed work across executors, handling critical functions: Maintaining complete execution plans · Scheduling tasks across available executors · Tracking task completion status · Managing shuffle metadata · Collecting results from distributed operations"

**The core failure mode (exact source):**
> "A 50-node cluster can underperform a 10-node setup when Databricks driver bottlenecks choke coordination."

**Detection thresholds (exact source):**
> "Sustained driver CPU above 90% means the driver struggles to process scheduling decisions quickly enough. Driver memory consistently exceeding 85% with frequent GC pauses signals pressure that eventually causes OOM failures."
>
> "Task scheduling delays consistently exceeding one to two seconds across stages—the driver can't assign work fast enough."

**Partition count danger threshold (exact source):**
> "Jobs with partition counts exceeding 10,000 create overwhelming scheduling overhead."

**Driver sizing reference configs (exact source):**

| Workload | Instance | Memory config |
|----------|----------|---------------|
| Heavy ETL | r5.2xlarge (8 cores, 64 GB) | `spark.driver.memory=50 GB`, `maxResultSize=8 GB` |
| Large analytics | r5.4xlarge (16 cores, 128 GB) | `spark.driver.memory=100 GB`, `maxResultSize=16 GB` |
| High-concurrency | c5.4xlarge (16 cores, 32 GB) | CPU-optimized for concurrent scheduling |

Source line for sizing formula:
> "Set spark.driver.memory to leave 15-20% headroom for off-heap usage and operating system requirements. A 64GB instance should configure driver memory around 50GB rather than pushing to 60GB."

**Partition target formula (exact source):**
> "A general guideline suggests 2-3 tasks per executor core as a starting point. A 20-node cluster with 8 cores per node has 160 cores—suggesting around 320-480 partitions as a reasonable range. Partition counts in the thousands signal potential Databricks driver bottlenecks from excessive task overhead."

**Code-level fix — avoid collect() (exact source):**
> "The collect() method pulls entire distributed DataFrames into driver memory, immediately creating memory pressure and network bottlenecks. Similarly, toPandas() converts distributed Spark DataFrames into single-machine Pandas DataFrames by moving all data through the driver. For a 100GB dataset, these operations intentionally centralize data on the driver."

**Broadcast limits (exact source):**
> "A 10GB broadcast table requires the driver to hold everything in memory, serialize it, and distribute copies to every executor. Limit broadcasts to genuinely small reference data (under 200MB)."

**Small file consolidation (exact source):**
> "Loading 50,000 small Parquet files then immediately calling coalesce(500) reduces task count from 50,000 to 500, dramatically lowering driver overhead. Target output file sizes between 128MB and 1GB for optimal driver efficiency."

**AQE config (exact source):**
> "Enable AQE with spark.sql.adaptive.enabled set to true. Configure spark.sql.adaptive.coalescePartitions.enabled to allow Spark to reduce partition counts when initial estimates prove excessive."

<div style="background-color: #FFEBEE; border-left: 6px solid #E53935; padding: 15px; margin: 10px 0; border-radius: 4px; color: #4E342E;">
  <strong style="color: #C62828;">🚨 CRITICAL</strong><br>
  Streaming workloads place unique demands on the driver. Source: "Each micro-batch requires complete driver coordination including reading source data, executing the streaming query, and checkpointing state. At sub-second batch intervals, the driver must complete all coordination tasks between batches to maintain streaming throughput." Monitor driver CPU continuously and consider increasing micro-batch intervals if CPU maxes out.
</div>

---

## 2. I/O Performance Tuning `[S2]`

**Why I/O dominates (exact source):**
> "Input/output operations are typically 100 to 1000 times slower than memory operations. This makes them the primary bottleneck in data processing workloads."

**Small file problem — exact numbers (exact source):**
> "A table with 50,000 small files totaling 100GB might consolidate to 400 optimally-sized files. Read times? Reduced by 10x or more through improved Databricks I/O performance."

**Optimal file size range (exact source):**
> "Files between 128MB and 1GB provide good performance across diverse query patterns. The 128MB to 256MB range works well for most production workloads."

**Shuffle amplification danger (exact source):**
> "A join between a 1TB transactions table and a 500GB customer table might shuffle 1.5TB across the network. If these tables undergo multiple join operations in sequence? The shuffle I/O compounds, moving terabytes of data repeatedly."

**Broadcast join threshold (exact source):**
> "A join between a 1TB fact table and a 200MB dimension table? Executes far faster by broadcasting the dimension table."

**Disk spill performance cliff (exact source):**
> "Operations that should execute entirely in memory become I/O bound. Performance? Drops by 5x to 50x."
>
> "Aggregations with high cardinality grouping keys frequently trigger disk spills that hurt Databricks I/O performance. When computing aggregates across millions of unique customer IDs, Spark maintains partial aggregates for each ID in memory."

**Memory config knobs (exact source):**
> "The spark.executor.memory setting determines total memory per executor. spark.memory.fraction controls how much memory is available for execution and storage versus system overhead."

**Column pruning — the 98% win (exact source):**
> "A query selecting three columns from a 200-column Parquet table reads only those three columns from storage. This reduces I/O volume by 98% compared to row-based formats, providing proportional Databricks I/O performance improvements."

**Z-ordering / Delta data skipping (exact source):**
> "Z-ordering collocates related values across multiple columns within files, increasing the likelihood that predicates filter out entire files. For a table frequently filtered by date and customer_id, Z-ordering by these columns clusters related values together. This improves data skipping rates from 20-30% to 70-80%, providing substantial Databricks I/O performance gains."

**Delta Cache (exact source):**
> "The Delta Cache stores copies of remote Parquet files on local SSDs attached to cluster nodes. This reduces read latency by 10x and eliminates cloud storage API calls and data transfer charges."

<div style="background-color: #FFFDE7; border-left: 6px solid #FDD835; padding: 15px; margin: 10px 0; border-radius: 4px; color: #5D4037;">
  <strong style="color: #F57F17;">⚠️ IMPORTANT NOTE</strong><br>
  AQE for I/O (exact source): "Enabling AQE provides automatic Databricks I/O performance optimization without requiring manual tuning for every query." But it is most effective for moderate partition variance; extreme spills still require explicit tuning of `spark.executor.memory` and `spark.memory.fraction`.
</div>

---

## 3. Join Type Selection `[S3]`

**Cost of wrong join (exact source):**
> "When Spark picks the wrong join type for your data, performance degrades 5 to 50 times."

**Join algorithm decision table (exact source):**

| Join Type | Use When | Mechanism |
|-----------|----------|-----------|
| BroadcastHashJoin | table < 200 MB | copies small table to every executor; no large-table shuffle |
| ShuffleHashJoin | 200 MB – 1 GB | shuffle both sides; build hash table; skip sort |
| SortMergeJoin | both sides > 1 GB | shuffle + sort + merge; default for large-to-large |
| CartesianProduct | **never intentional** | every row × every row; 10k × 10k = 100M rows |

**Broadcast threshold config (exact source):**
> "You can adjust this with spark.sql.autoBroadcastJoinThreshold (default 10MB, but 200MB is common for clusters with sufficient memory)."

**AQE dynamic join conversion (exact source):**
> "It dynamically adjusts partition counts, handles data skew by splitting and replicating skewed partitions, sometimes even converts to broadcast joins mid-execution if runtime statistics show one side is actually small enough."

**Broadcast failure mode (exact source):**
> "Broadcast joins fail spectacularly when you accidentally broadcast a table that's too large. Driver runs out of memory, executors crash, the query dies."

**Detecting wrong join type via query plan (exact source):**
> - `BroadcastHashJoin with tables over 500MB` – likely to cause memory issues
> - `SortMergeJoin with tables under 50MB` – unnecessary sorting overhead
> - `CartesianProduct joins` – almost always unintentional and problematic

**Statistics drift — real-world risk (exact source):**
> "A table that was 50MB at creation but grew to 5GB will cause broadcast join failures if statistics weren't updated to reflect the new size."

```sql
-- Update statistics to prevent stale optimizer decisions
ANALYZE TABLE table_name COMPUTE STATISTICS;
```

<div style="background-color: #E8F5E9; border-left: 6px solid #43A047; padding: 15px; margin: 10px 0; border-radius: 4px; color: #1B5E20;">
  <strong style="color: #2E7D32;">✅ TIP</strong><br>
  From S3: For Scala/Java, you can force a join hint: `products.join(broadcast(categories), "category_id")`. Always profile first — AQE may already handle moderate cases automatically.
</div>

---

## 4. Executor OOM Prevention `[S4]`

**Architecture (exact source):**
> "Each Databricks executor runs as a JVM process with memory divided between execution (for shuffles and joins), storage (for caching), and user memory (for data structures). Why is available executor memory typically less than total instance memory? The platform reserves memory for internal services and implements safeguards to prevent container failures."

**Partition sizing rule (exact source):**
> "Target partition sizes between 200MB and 500MB for most workloads. Calculate optimal partition counts by dividing total dataset size by target partition size. For a 1TB dataset with 300MB target partitions, you need approximately 3,400 partitions."

**OOM workload sizing table (exact source):**

| Workload | Executor Memory |
|----------|----------------|
| Light analytics | 2 – 4 GB |
| Standard ETL | 4 – 8 GB |
| Heavy aggregations / complex transforms | 8 – 16 GB |
| ML (model training, feature engineering) | 16 – 32 GB + reduced cores |

**Memory headroom rule (exact source):**
> "Set spark.driver.memory to leave 15-20% headroom for off-heap usage and operating system requirements."

**More cores = less memory per task (exact source):**
> "An executor with 8GB memory and 4 cores provides 2GB per task, while the same executor with 2 cores offers 4GB per task. Match core counts to your memory requirements rather than maximizing parallelism."

**Kryo serialization savings (exact source):**
> "The default Java serializer creates verbose object representations. Kryo serialization cuts memory footprint by 2x to 10x for many workloads. Enable Kryo in Databricks clusters through spark.serializer configuration."

```scala
// Enable Kryo serialization
spark.conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
```

**Data type savings (exact source):**
> "A string date uses 10 bytes plus overhead, while timestamp types use 8 bytes with better performance."

**Dangerous aggregation patterns to avoid (exact source):**
> - "`collect_list` aggregation builds entire arrays in executor memory"
> - "`Explode` operations multiply rows and memory consumption"
> - "Window functions with large partition ranges materialize substantial data per executor"

**Cache eviction signal (exact source):**
> "High eviction rates signal a problem. You have insufficient executor memory for your caching workload."

<div style="background-color: #FFEBEE; border-left: 6px solid #E53935; padding: 15px; margin: 10px 0; border-radius: 4px; color: #4E342E;">
  <strong style="color: #C62828;">🚨 CRITICAL</strong><br>
  OOM cascade (exact source): "A single oversized partition or memory intensive operation can trigger executor failures that ripple across your entire cluster, creating a domino effect where healthy executors compensate for failed ones until they too run out of memory."
</div>

---

## 5. Data Skew — 5 Detection Signals `[S5]`

**Hidden cost of skew (exact source):**
> "Your Databricks cluster shows 85% CPU utilization. Tasks complete. Jobs finish successfully. Everything looks fine. Until you notice one critical detail: that job consuming $40,000 monthly should complete in 45 minutes but consistently takes 4 hours."

### Signal 1 — Task Duration Variance

> "The median task finishes in 45 seconds while the maximum task runs for 38 minutes. This 50x variance screams Databricks data skew."

AQE limits (exact source):
> "AQE excels at handling the moderate skew common in most workloads. Extreme variance requires additional strategies."

### Signal 2 — Partition Size Distribution

**Skew ratio thresholds (exact source):**

| Skew Ratio (max ÷ avg) | Severity |
|------------------------|----------|
| < 3 | Acceptable |
| 3 – 10 | Moderate — requires attention |
| > 10 | Severe — demands immediate remediation |

### Signal 3 — Shuffle Read/Write Disparities

> "Task 47 reads 6.8 GB while 195 other tasks average 140 MB each."

**Adding partitions doesn't fix skew (exact source):**
> "When Databricks data skew exists, adding partitions helps minimally because the skewed data still concentrates in a few partitions regardless of total partition count. You need to address the distribution, not just add more buckets."

Key config (exact source):
> "`spark.sql.shuffle.partitions` controls parallelism during shuffle operations. Default values rarely match actual data distributions."

### Signal 4 — Executor Memory Imbalance

> "Executor 7 consistently hits 96–98% memory utilization, triggering frequent garbage collection pauses. Meanwhile, executors 2, 4, 9, 11, and 15 hover around 15–25% memory usage."

Spill chain (exact source):
> "Disk spills involve serializing data, writing to storage, and reading back later. This process runs 10–100x slower than in-memory operations. Spill metrics in Spark UI quantify the impact, often showing gigabytes or terabytes spilled during shuffle operations."

### Signal 5 — Stage Progress Plateaus

> "Stage 3 races from 0% to 94% completion in six minutes. Then progress stalls. The remaining 6% of tasks takes another 42 minutes to complete."

> "During this plateau, 94% of cluster executors sit idle while a few process the skewed partitions. You're paying for the entire cluster while using a fraction of its capacity."

**Straggler threshold (exact source):**
> "Five straggler tasks taking 20–50x longer than the median is screams Databricks data skew requiring immediate attention."

<div style="background-color: #FFFDE7; border-left: 6px solid #FDD835; padding: 15px; margin: 10px 0; border-radius: 4px; color: #5D4037;">
  <strong style="color: #F57F17;">⚠️ IMPORTANT NOTE</strong><br>
  Skew DAG cascade (exact source): "When Stage 3 plateaus waiting for stragglers, Stage 4 can't begin. The delay cascades through the entire job execution, extending total runtime and wasting compute resources across multiple stages. One skewed stage poisons your entire pipeline."
</div>

---

## 6. Performance Numbers Summary `[S6]`

> "The most impactful optimization approaches focus on three core areas: intelligent cluster sizing and autoscaling configuration, proactive data skew detection and prevention, and query-level improvements through proper partitioning and caching strategies. These methods typically deliver 300-800% performance improvements while reducing compute costs by 40-60%."

**Cluster utilization sweet spot (exact source):**
> "The sweet spot for most workloads involves clusters that maintain 70-85% resource utilization during peak processing. Lower utilization wastes money. Higher utilization creates resource contention that kills performance."

**Skew scaling risk (exact source):**
> "A retail analytics team runs daily customer behavior analysis. Their job processes 500GB of transaction data but takes six hours to complete. Following standard practices, they double their cluster size. Result? The job now takes seven hours and costs twice as much. The problem wasn't compute power. Their data had massive skew problems. One partition contained 80% of the records while hundreds of other partitions sat nearly empty."

**Z-ordering data skipping numbers (from S2):**
> "This improves data skipping rates from 20-30% to 70-80%."

**Query optimization impact (exact source):**
> "Take predicate pushdown as an example. When you filter data early in your query execution, Spark can eliminate irrelevant partitions before reading them from storage. The difference between scanning 1TB versus 100GB changes everything about job execution time and cost."

**Caching multiplier (exact source):**
> "Effective methods require understanding what to cache, when to cache it, and how long to keep cached data in memory. Teams that understand intelligent caching see 5-10x performance improvements on jobs that reuse intermediate results."

<div style="background-color: #E3F2FD; border-left: 6px solid #1E88E5; padding: 15px; margin: 10px 0; border-radius: 4px; color: #0D47A1;">
  <strong style="color: #1565C0;">ℹ️ NOTE</strong><br>
  The "300–800% performance improvement" and "40–60% cost reduction" figures come from the S6 article which is an Insights/SEO page (Aug 2025). While it cites real scenarios, it reads as more editorial/marketing than the deeply technical Oct 2025 articles. Treat these headline numbers as directional benchmarks rather than controlled study results. The specific operational numbers in S1–S5 (50x task variance, 10x file read improvement, 5–50x spill slowdown) are more grounded in observable Spark UI metrics.
</div>

---

## Quick-Reference Config Cheatsheet

```properties
# Driver
spark.driver.memory                          = 50g        # 15-20% below instance RAM
spark.driver.maxResultSize                   = 8g         # ~15-20% of driver memory

# AQE
spark.sql.adaptive.enabled                   = true
spark.sql.adaptive.coalescePartitions.enabled = true

# Join threshold
spark.sql.autoBroadcastJoinThreshold         = 200m       # default is 10m

# Shuffle
spark.sql.shuffle.partitions                 = <computed> # default 200, usually too low

# Serialization
spark.serializer                             = org.apache.spark.serializer.KryoSerializer

# Partition targets
# target: 200–500 MB per partition
# formula: total_bytes / 300_MB = partition_count
# driver task ratio: 2–3 tasks per executor core
```
