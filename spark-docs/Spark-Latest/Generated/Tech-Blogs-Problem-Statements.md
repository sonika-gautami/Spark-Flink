Here's a clean list of **real Spark production problems/challenges** from company engineering blogs, with just the problem statement and publish date.

---

### 1. **Uber** — Sep 25, 2025
2M+ daily Spark applications stuck on Spark 2.4; security CVEs, no Kubernetes-native support, no AQE / dynamic partition pruning, missing Koalas, blocking Gluten/Velox adoption. Manually migrating 20,000 scheduled workflows across thousands of teams was infeasible.

### 2. **Uber** — Jun 12, 2025
18,000 Hive ETL workflows generated ~5M queries/month and ~150K interactive queries/month, consuming a huge share of YARN. Forcing every team to manually rewrite Hive → Spark SQL was not viable.

### 3. **Uber** — Jul 7, 2022
Default Spark shuffle writes to executor local disk caused massive read/write amplification (memory buffer → spill files → merge → final shuffle files). Local disk became the bottleneck and executor loss meant losing shuffle data.

### 4. **Pinterest** — Feb 17, 2026
OOM errors were a persistent headache for years across 90K+ daily Spark jobs. Jobs failed late in execution (after hours), forcing engineers to manually tweak memory settings, disrupting downstream pipelines and increasing on-call load.

### 5. **Pinterest** — Oct 7, 2025 (Moka, Part 1)
Legacy Hadoop platform couldn't support GPU compute, newer JDK versions, ARM/Graviton instances, or proper autoscaling. Operational and maintenance costs were high, and developer velocity was poor.

### 6. **Pinterest** — Jul 12, 2021
Ad-hoc Spark SQL applications were over-allocating executor and driver memory (wasted cluster cost), while other applications crashed with OOM. Users had no way to preemptively catch memory issues before re-tuning.

### 7. **Pinterest (Hive → Spark SQL Migration)** — Databricks Summit 2022
10,000+ Hive queries needed migration to Spark SQL. Behavioral differences between Hive and Spark SQL (null handling, type coercion, function parity gaps) caused query failures and incorrect results.

### 8. **LinkedIn** — Mar 9, 2023
~25M JAR uploads (~45TB) to HDFS daily — ~10% of total HDFS write operations. Over 2,000 hours/day of compute were spent just uploading JAR dependencies before Spark jobs could even start.

### 9. **Airbnb** — Jun 29, 2023 (Data + AI Summit)
Hundreds of thousands of daily Spark 2.4 jobs (most of Airbnb's offline compute) had to move to Spark 3. Manual validation of correctness and performance for every pipeline was prohibitively expensive.

### 10. **Airbnb (Sputnik)** — Sep 11, 2020
95% of Airbnb data pipelines were daily Hive batch jobs. Data engineers had to manually create Hive tables, add descriptions/comments/partitioning, and write boilerplate code for date filtering and orchestration before every pipeline could even run for the first time.

### 11. **Netflix (Data Lineage)** — Mar 25, 2019
With every Spark upgrade, the Spark plan changed, causing "continuous and unexpected surprises" for the lineage ingestion layer. The ingestion layer's support for multiple patterns added significant operational complexity.

### 12. **Netflix (AutoOptimize)** — Dec 21, 2020
Iceberg tables required ongoing tuning — file merging, target file size, and other table-level parameters — but doing this manually across the data warehouse didn't scale.

### 13. **Netflix (Incremental Processing)** — Nov 20, 2023
Daily aggregation jobs had to handle late-arriving data, forcing teams to hard-code lookback windows (re-processing N days every run). This wasted compute and caused complexity in business logic.

### 14. **Netflix (Distributed Time Travel)** — Apr 18, 2017
Feature engineering code had to be implemented twice — once in Hive/Spark for offline experimentation, once again for online microservices — because online ML inference needed feature generation inside Netflix's SOA, not from Hive tables.

### 15. **Netflix (Recommendation Pipeline Optimization)** — Spark Summit ~2018
Individual stages in the Spark ML PipelineStage framework were optimized in isolation, but cross-stage coordination was missing. This caused redundant scans and unnecessary wide shuffles across the pipeline DAG.

### 16. **Statsig** — Jun 14, 2023
At 30B events/day growing 30–40% month-over-month, Spark optimizations from one month became obsolete the next. Engineers spent more time on Spark tuning than building features; performance issues, pipeline bottlenecks, and storage limits kept recurring.

### 17. **GoDaddy** — 2023 (AWS Big Data Blog)
After migrating 800-node Hadoop / 2.5 PB workload to EMR on EC2, scalability challenges emerged due to the sheer multitude of jobs. Resource-intensive jobs needed continuous fine-tuning to control batch workload spend.

### 18. **Meta (Facebook) — Spark @ Scale 60TB+** — Aug 31, 2016
A 60TB+ production workload replacing legacy Hive/MapReduce jobs hit shuffle-size limits, task-serialization issues, fetch failures, and required custom snappy/PipedRDD/Sorter buffer patches at Spark scale.

### 19. **Meta (Facebook) — Tuning Spark at Scale** — Databricks Summit ~2017–2018
Tens of thousands of Spark jobs/day across thousands of nodes processing hundreds of TBs hit issues with G1GC fragmentation (Humongous Allocations >32 MB), external shuffle service overload, and fetch failures.

### 20. **eBay (ADBMS → Spark Migration)** — Spark Summit ~2018
~5,000 target tables (~22 PB) and ~20,000 intermediate tables, processing ~40 PB/day of relational data, had to migrate from a legacy analytical DBMS to Spark within a ~1 year timeline. ~90% had to be auto-migrated.

### 21. **DoorDash (CDC + Spark Streaming + Delta Lake)** — Jun 28, 2023
Legacy ETL system had ~24-hour data delays and was "flaky" across 150+ source databases. High operational overhead made it impossible to deliver near-real-time data reliably.

### 22. **Salesforce Einstein (Partitions)** — Jul 18, 2024
Relying on Spark default partitioning configuration led to up to a 70% performance gap. Wrong partition counts caused either under-utilized executors (too few partitions) or excessive scheduling overhead (too many partitions).

### 23. **Salesforce (Activity Data Lake)** — Apr 21, 2022
A long-running compaction Spark job died after 15 hours with OOM. Increasing memory and executors didn't help; each failure required cleaning up dirty intermediate files. Spark Streaming micro-batches also produced too many small files downstream.

### 24. **Walmart Global Tech (Sparklens)** — Jul 14, 2022
Spark jobs had a high gap between Total WallClock Time and Critical Path Time (e.g., 16m 09s vs 10m 46s), but engineers had no easy way to identify *which* stages were the bottleneck or whether more executors would actually help.

### 25. **Flipkart (Supply Planning)** — Dec 9, 2025
19 supply-planning Spark plans took too long to complete daily — couldn't fit into a 1-day window. Needed to cut runtime *without* altering core business logic, while staying stable for other jobs on the shared cluster.

### 26. **Baidu + Intel (origin of AQE)** — Spark Summit ~2018
Static shuffle partition counts didn't fit all query stages: too small → spill and OOM; too large → scheduling overhead, excessive I/O, too many small output files. Tuning each query manually in production was impractical.

### 27. **Tencent (Auto-Tuning at Scale)** — VLDB 2023
25K production Spark tasks across the Tencent data platform had to be tuned across 30 significant configuration parameters — manual tuning per task was impossible at this scale.

### 28. **Databricks (Versionless Spark)** — Oct 7, 2025
The classic Spark upgrade model forced users to upgrade manually, usually at significant delay. Workloads broke on every major version, APIs changed, and developers spent weeks fixing jobs just to catch up — slowing adoption of features, performance fixes, and security patches.

### 29. **Google Cloud (Lightning Engine)** — May 30, 2025
At 10TB+ dataset sizes, open-source Spark's query optimizer and execution engine left significant performance on the table — particularly around Bloom filter implementations, subquery scans, partial aggregation shuffles, and Iceberg/Delta row-group pruning.

---

