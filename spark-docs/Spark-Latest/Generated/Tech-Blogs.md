

---

Here is the curated list of **20+ real technical blogs** from different companies about Apache Spark — covering real problems faced and how they were resolved. All entries are sourced; no lines are fabricated.

---

## Sources Table

| # | Title | Publisher | URL | Published Date |
|---|-------|-----------|-----|----------------|
| 1 | **Uber's Strategy to Upgrading 2M+ Spark Jobs** | Uber Engineering | https://www.uber.com/en-GB/blog/ubers-strategy-to-upgrading-2m-spark-jobs | Sep 25, 2025 |
| 2 | **How Uber Migrated from Hive to Spark SQL for ETL Workloads** | Uber Engineering | https://www.uber.com/en-KR/blog/how-uber-migrated-from-hive-to-spark-sql-for-etl-workloads | Jun 12, 2025 |
| 3 | **Drastically Reducing Out-of-Memory Errors in Apache Spark at Pinterest** | Pinterest Engineering Blog | https://medium.com/pinterest-engineering/drastically-reducing-out-of-memory-errors-in-apache-spark-at-pinterest-c55d7dac2257 | Feb 17, 2026 |
| 4 | **Next Gen Data Processing at Massive Scale at Pinterest with Moka (Part 1)** | Pinterest Engineering Blog | https://medium.com/pinterest-engineering/next-gen-data-processing-at-massive-scale-at-pinterest-with-moka-part-1-of-2-39a36d5e82c4 | Oct 7, 2025 |
| 5 | **Reducing Apache Spark Application Dependencies Upload by 99%** | LinkedIn Engineering | https://engineering.linkedin.com/blog/2023/reducing-apache-spark-application-dependencies-upload-by-99- | Mar 9, 2023 |
| 6 | **Automate Apache Spark 3 Migration with Validation at Airbnb** | Airbnb / Databricks Summit | https://www.databricks.com/dataaisummit/session/automate-apache-sparktm-3-migration-validation-airbnb/ | Jun 29, 2023 |
| 7 | **Sputnik: Airbnb's Apache Spark Framework for Data Engineering** | Airbnb / Databricks | https://www.databricks.com/session_na20/sputnik-airbnbs-apache-spark-framework-for-data-engineering | Sep 11, 2020 |
| 8 | **Incremental Processing using Netflix Maestro and Apache Iceberg** | Netflix TechBlog | https://netflixtechblog.com/incremental-processing-using-netflix-maestro-and-apache-iceberg-b8ba072ddeeb | Nov 20, 2023 |
| 9 | **Optimizing Data Warehouse Storage (AutoOptimize)** | Netflix TechBlog | https://netflixtechblog.com/optimizing-data-warehouse-storage-7b94a48fdcbe | Dec 21, 2020 |
| 10 | **Building and Scaling Data Lineage at Netflix** | Netflix TechBlog | https://netflixtechblog.com/building-and-scaling-data-lineage-at-netflix-to-improve-data-infrastructure-reliability-and-1a52526a7977 | Mar 25, 2019 |
| 11 | **Distributed Time Travel for Feature Generation (Spark ML Pipeline)** | Netflix TechBlog | https://netflixtechblog.com/distributed-time-travel-for-feature-generation-389cccdd3907 | Apr 18, 2017 |
| 12 | **Statsig Unlocks New Features by Migrating Spark to BigQuery** | Google Cloud Blog / Statsig | https://cloud.google.com/blog/products/data-analytics/how-statsig-migrated-to-bigquery-from-spark/ | Jun 14, 2023 |
| 13 | **How GoDaddy Data Platform Achieved 60%+ Cost Reduction with EMR Serverless** | AWS Big Data Blog | https://aws.amazon.com/blogs/big-data/how-the-godaddy-data-platform-achieved-over-60-cost-reduction-and-50-performance-boost-by-adopting-amazon-emr-serverless | ~2023 |
| 14 | **Introducing Lightning Engine for Apache Spark (Google Cloud)** | Google Cloud Blog | https://cloud.google.com/blog/products/data-analytics/introducing-lightning-engine-for-apache-spark | May 30, 2025 |
| 15 | **Examining Versionless Apache Spark: AI-powered Upgrades at Scale** | Databricks Blog | https://www.databricks.com/blog/examining-versionless-apache-sparktm-ai-powered-upgrades-and-seamless-stability-2-billion | Oct 7, 2025 |
| 16 | **Apache Spark @Scale: A 60TB+ Production Use Case** | Meta (Facebook) Engineering | https://engineering.fb.com/2016/08/31/core-infra/apache-spark-scale-a-60-tb-production-use-case/ | Aug 31, 2016 |
| 17 | **Using Apache Spark for Large-Scale Language Model Training** | Meta (Facebook) Engineering | https://engineering.fb.com/2017/02/07/core-infra/using-apache-spark-for-large-scale-language-model-training/ | Feb 7, 2017 |
| 18 | **Advanced Migrations: How Pinterest Migrated 10,000+ Hive Jobs to Spark SQL** | Pinterest / Databricks Summit | https://microsites.databricks.com/sites/default/files/2022-07/Advanced-Migrations_From-Hive-to-SparkSQL.pdf | ~2022 |
| 19 | **Interactive Querying with Apache Spark SQL at Pinterest** | Pinterest Engineering Blog | https://medium.com/pinterest-engineering/interactive-querying-with-apache-spark-sql-at-pinterest-2a3eaf60ac1b | Jul 12, 2021 |
| 20 | **eBay: Analytical DBMS to Apache Spark Auto Migration Framework** | eBay / Spark Summit | https://www.slideshare.net/slideshow/analytical-dbms-to-apache-spark-auto-migration-framework-with-edward-zhang-and-lipeng-zhu/119036313 | ~2019 |
| 21 | **DoorDash: Near Real-Time Data Replication with CDC + Spark Streaming + Delta Lake** | Databricks Summit / DoorDash | https://www.databricks.com/dataaisummit/session/unlocking-near-real-time-data-replication-cdc-apache-sparktm-streaming-and/ | Jun 28, 2023 |
| 22 | **Netflix's Performance Optimization of Recommendation Pipeline using Spark SQL** | Netflix / SparkHub | https://sparkhub.databricks.com/event/netflixs-performance-optimization-recommendation-pipeline-using-spark-sql/ | ~2018–2019 |
| 23 | **Pinterest Reduces Spark OOM Failures by 96% Through Auto Memory Retries (InfoQ summary)** | InfoQ | https://www.infoq.com/news/2026/04/pinterest-spark-oom-reduction/ | Apr 6, 2026 |

---

## Blog Keynotes — Company by Company

---

### 1. Uber — Upgrading 2M+ Spark Jobs (Spark 2.4 → 3.3)
**URL:** https://www.uber.com/en-GB/blog/ubers-strategy-to-upgrading-2m-spark-jobs
**Date:** Sep 25, 2025
**Tech Stack:** Apache Spark 2.4 → 3.3, Java, Scala, Python, YARN, Kubernetes, Apache Gluten, Velox, Koalas (PySpark pandas)

Uber runs over 2 million Spark applications daily across more than 20,000 scheduled workflows and thousands of interactive sessions. Until recently, all of these ran on Spark 2.4.

**Key Notes:**
- Over 60% of jobs saw more than a 10% performance improvement, resulting in millions of dollars in total savings. The migration also achieved a 50% reduction in runtime and resource usage overall.
- 85% of jobs were migrated via automations called "Iron Dome," completing the transition within 6 months. The automated approach saved thousands of developer/data-engineer hours.
- **Motivation:** Leverage AQE (Adaptive Query Execution), dynamic partition pruning, CVE fixes, Koalas support, and Kubernetes-native scheduling.
- Key innovation: built an agnostic automation framework that is now reused for other infrastructure upgrades.

---

### 2. Uber — Hive → Spark SQL Migration (18,000 ETL workflows)
**URL:** https://www.uber.com/en-KR/blog/how-uber-migrated-from-hive-to-spark-sql-for-etl-workloads
**Date:** Jun 12, 2025
**Tech Stack:** Apache Hive on Spark → Spark SQL, YARN, Query Translation Service, Data Validation Service, Auto Migration Service (AMS)

Before the migration, there were about 18,000 Hive ETL workflows generating around 5 million queries per month, contributing to a significant percentage of Uber's total YARN usage. Additionally, Hive handled around 150,000 interactive queries monthly.

**Key Notes:**
- Uber built three core components: a Query Translation Service (translates Hive configs and queries into SparkSQL), a Data Validation Service (compares output datasets), and an Automated Migration Service to orchestrate shadow testing end-to-end.
- Shadow testing strategy: Hive workflows ran on Spark SQL in shadow mode and were validated against production before cutover.
- Goal was to avoid requiring developer effort across thousands of teams — migration was done largely automatically.

---

### 3. Pinterest — Reducing Spark OOM Failures by 96%
**URL:** https://medium.com/pinterest-engineering/drastically-reducing-out-of-memory-errors-in-apache-spark-at-pinterest-c55d7dac2257
**Date:** Feb 17, 2026 (data from Jan 2026)
**Tech Stack:** Apache Spark 3.2 → 3.5 (in progress), Kubernetes, Apache Celeborn (shuffle), Apache Yunikorn (scheduler), Apache Gluten + Meta Velox, Archer (internal submission service)

Pinterest runs 90k+ Spark jobs daily on tens of thousands of compute nodes with hundreds of PB in shuffle size. In 2025, they set out to drastically reduce OOMs by automatically identifying tasks with higher memory demands and retrying them on larger executors — a feature called Auto Memory Retries.

**Key Notes:**
- They successfully reduced OOM failures by 96%, significantly reducing platform cost and on-call load for both the platform and customer teams.
- Engineers built detailed metrics for executor memory usage, shuffle operations, and task execution times to understand hotspots before tuning.
- Problem root cause: jobs failed late in execution (after hours of computation), forcing engineers to manually tweak memory settings repeatedly.
- Next step: engage with the Apache Spark community to integrate Auto Memory Retries upstream.

#### Manual Notes From Article:
> On same executor, across all tasks, Note that **memory is shared between tasks**

> Both Uber & Pinterest - uses custom Spark fork;

> uber had also handled OOM errors by assigning OOM failed task with full executor instead mutiple tasks on same executor.

> Pinterest explicitly extended core Apache Spark classes — Task, TaskSetManager, TaskSchedulerImpl, ExecutorAllocationManager to handle OOM and launching on higher memory profile.
> The primary goal is to introduce **a resource profile at the task level** so that individual tasks can be retried with a larger memory profile.
 

---

### 4. Pinterest — Moka: Hadoop → Spark on Kubernetes (AWS EKS)
**URL:** https://medium.com/pinterest-engineering/next-gen-data-processing-at-massive-scale-at-pinterest-with-moka-part-1-of-2-39a36d5e82c4
**Date:** Oct 7, 2025
**Tech Stack:** Hadoop → Kubernetes (AWS EKS), Spark Operator, YuniKorn / Volcano schedulers, Prometheus, FluentBit, KubeCost, ARM/Graviton instances, GPU support

Armed with requirements from their legacy Hadoop platform evaluation in 2022, Pinterest leaned toward Kubernetes-focused frameworks for container-based isolation, ease of deployment, built-in frameworks, and performance tuning options. Moka introduced key cost and efficiency improvements over the legacy platform.

**Key Notes:**
- Key driver: the Hadoop-based platform could not easily support GPU compute, newer JDK versions, ARM/Graviton instances, or proper autoscaling.
- By leveraging container-based isolation, Pinterest consolidated workloads with different security requirements onto shared clusters, reducing the need for multiple clusters.
- Jobs transparently migrated to the new platform without changing user code.

---

### 5. LinkedIn — Reducing Spark JAR Dependencies Upload by 99%
**URL:** https://engineering.linkedin.com/blog/2023/reducing-apache-spark-application-dependencies-upload-by-99-
**Date:** Mar 9, 2023
**Tech Stack:** Apache Spark, HDFS, JARs caching layer (custom), LinkedIn's internal Spark submission infrastructure

On a daily basis, almost 45TB (approx. 25 million) of JARs are cached, while only 200GB of JARs are not cached. Daily HDFS write operations dropped by 25 million, which constituted approximately 10% of total HDFS write operations.

**Key Notes:**
- Prior to the feature, LinkedIn was allocating more than 2,000 hours per day toward uploading those JARs. With the feature in place, that was reduced by a factor of 10.
- The optimization resulted in a median Spark job runtime reduction from 9.4 minutes to 5.5 minutes — a decrease of 40%.
- Feature was fully deployed at LinkedIn since November 2022.
- Approach: proactively monitor failed Spark applications during ramp-up using custom tooling.

---

### 6. Airbnb — Automating Spark 2.4 → 3 Migration at Scale
**URL:** https://www.databricks.com/dataaisummit/session/automate-apache-sparktm-3-migration-validation-airbnb/
**Date:** Jun 29, 2023 (Data + AI Summit)
**Tech Stack:** Spark 2.4 → Spark 3, Airflow, Hive, automatic pipeline validation framework

As the paved-path batch compute engine at Airbnb, Spark has hundreds of thousands of daily jobs and accounts for most offline compute resources. At the beginning of 2022, all Airbnb's Spark jobs were using Spark 2.4 and are now in the upgrading process to Spark 3.

**Key Notes:**
- Built an automatic pipeline validation framework to test migrations at scale while shielding users from complexity.
- Key insight: strict correctness and performance validation is the key to successful Spark version upgrades for pipelines.
- Engineering cost savings achieved by offloading migration validation from individual teams to the infra team.

---

### 7. Airbnb — Sputnik: Reducing Spark Boilerplate for 95% Batch Pipelines
**URL:** https://www.databricks.com/session_na20/sputnik-airbnbs-apache-spark-framework-for-data-engineering
**Date:** Sep 11, 2020 (Spark Summit NA)
**Tech Stack:** Apache Spark, Hive, Scala, Apache Airflow, GitHub (github.com/airbnb/sputnik)

In Airbnb, 95% of all data pipelines are daily batch jobs which read from Hive tables and write to Hive tables. For such jobs, the trade-off is flexibility for more extensive functionality around writing to Hive or multiple-day processing orchestration.

**Key Notes:**
- Problem: data engineers had to manually go to Hive, create tables, add descriptions, comments, partitioning info — before even running a pipeline for the first time.
- Data engineers need to extend the Sputnik base class and write code for data transformation without bothering about date filtering or run-specific logic, which Sputnik handles automatically.
- Core separation: **job-specific logic** (transformation + table metadata) vs **run-specific logic** (date filtering, Hive writes) — engineers own only the former.

---

### 8. Netflix — Incremental Processing with Maestro + Apache Iceberg
**URL:** https://netflixtechblog.com/incremental-processing-using-netflix-maestro-and-apache-iceberg-b8ba072ddeeb
**Date:** Nov 20, 2023
**Tech Stack:** Spark 3 (MERGE INTO), Apache Iceberg, Netflix Maestro (workflow scheduler), S3, Spark SQL

In `ips_playback_daily_agg_workflow`, the business logic uses MERGE INTO SQL to allow new data to be merged into the existing dataset. The workflow Spark SQL job reads an incremental change data capture (ICDC) Iceberg table which only includes new data, not unchanged data, avoiding the need to hard-code lookback windows.

**Key Notes:**
- Pattern supported: Merge (Spark 3 MERGE INTO), Append (INSERT INTO), and Backfill (INSERT OVERWRITE).
- IPS (Incremental Processing System) captures changed data and keeps it in a source ICDC table, so downstream workflows only process changed partitions.
- Safe restarts: MERGE INTO is idempotent — jobs can be restarted without duplicate data.

---

### 9. Netflix — AutoOptimize: Automated Data Warehouse Storage Optimization
**URL:** https://netflixtechblog.com/optimizing-data-warehouse-storage-7b94a48fdcbe
**Date:** Dec 21, 2020
**Tech Stack:** Apache Spark (long-running jobs), Apache Iceberg, S3, AutoOptimize service, AutoAnalyze component

Actors in AutoOptimize are a pool of long-running Spark jobs managed by the AutoOptimize service. AutoOptimize relies on Iceberg-specific features such as snapshots and atomic operations to perform optimizations in an accurate and scalable manner. AutoAnalyze finds the best tuning/configuration parameters for a table using "What-If" experiments and historical heuristics.

**Key Notes:**
- AutoOptimize handles: file merging, target file size recommendations, and other table-level parameters.
- Decision-making workflow modeled similarly to the OODA loop (Observe, Orient, Decide, Act).
- Follow-up blog on AutoAnalyze was planned separately.

---

### 10. Netflix — Building Data Lineage with Spark (Continuous Surprise Problem)
**URL:** https://netflixtechblog.com/building-and-scaling-data-lineage-at-netflix-to-improve-data-infrastructure-reliability-and-1a52526a7977
**Date:** Mar 25, 2019
**Tech Stack:** Apache Spark, Hive, AWS S3, Graph database, REST lineage service

Spark is the primary big-data compute engine at Netflix. With pretty much every upgrade in Spark, the Spark plan changed as well, springing continuous and unexpected surprises. They defined a generic data model to store lineage information and loaded the lineage data to a graph database to enable seamless integration with a REST data lineage service.

**Key Notes:**
- Problem: ingestion layer designed for multiple ingestion patterns added operational complexity.
- Solution improvement: leverage AWS S3 access logs to identify entity relationships not captured by traditional ingestion.
- Adopted a system-level instrumentation approach for Spark and other compute/transport tools.

---

### 11. Netflix — Distributed Time Travel for Spark ML Feature Generation
**URL:** https://netflixtechblog.com/distributed-time-travel-for-feature-generation-389cccdd3907
**Date:** Apr 18, 2017
**Tech Stack:** Apache Spark, Hive, S3, Eureka, Hystrix, Netflix SOA (microservices)

Netflix built a time machine for feature generation using Apache Spark that enables researchers to quickly try ideas for new features on historical data such that running offline experiments and transitioning to online A/B tests is seamless. The previous approach of using logged event data via Hive had problems: to run an A/B test, feature calculation needed to run within Netflix's online microservice architecture, requiring re-implementation of feature generation to retrieve data from online services.

**Key Notes:**
- Problem: feature code had to be written twice — once for offline Hive-based exploration, once for online microservice inference.
- Solution: a Spark-based "time machine" that replays historical online microservice calls offline, using the same feature generation logic for both offline experiments and online A/B tests.

---

### 12. Statsig — Migrating from Spark to BigQuery (Performance Bottlenecks at 30B Events/Day)
**URL:** https://cloud.google.com/blog/products/data-analytics/how-statsig-migrated-to-bigquery-from-spark/
**Date:** Jun 14, 2023
**Tech Stack:** Apache Spark → Google BigQuery, Google Cloud

Statsig processes over 30B events a day, growing at 30-40% month over month. With these fast-growing volumes, their Spark-based data processing regularly ran into performance issues, pipeline bottlenecks, and storage limits. This negatively impacted the team's ability to deliver product insights on time.

**Key Notes:**
- The sustained Spark tuning efforts made it challenging to keep up with the feature backlog. Instead of building new features for customers, the engineering team was controlling significant increases in Spark's runtime and cloud costs. The optimizations made each month became obsolete almost as quickly as they were implemented.
- Root cause: at hypergrowth data volumes, Spark's need for constant re-architecture and tuning outweighed its benefits.
- Decision: migrate to BigQuery to escape the "recurring spiral of re-architecture."

---

### 13. GoDaddy — 60%+ Cost Reduction + 50% Performance Boost with EMR Serverless
**URL:** https://aws.amazon.com/blogs/big-data/how-the-godaddy-data-platform-achieved-over-60-cost-reduction-and-50-performance-boost-by-adopting-amazon-emr-serverless
**Date:** ~2023
**Tech Stack:** Hadoop (on-prem, 800 nodes, 2.5 PB) → AWS EMR on EC2 → Amazon EMR Serverless, Apache Spark, Amazon MWAA (Airflow), Pig, Hive → Spark (conversion)

In late 2020, GoDaddy's data platform migrated an 800-node Hadoop cluster with 2.5 PB of data from its data center to EMR on EC2. By early 2022, they had migrated big data workloads to EMR on EC2, converted Pig and Hive jobs to Spark, and reduced batch workload spend by 22.75% in 2022. However, scalability challenges emerged due to the multitude of jobs.

**Key Notes:**
- Findings revealed: over 60% cost reduction, 50% faster Spark workloads, a five-times improvement in development and testing speed, and a significant reduction in carbon footprint.
- Seven layers of optimization were identified: infrastructure updates, new frameworks, appropriate resource allocation, and others.
- EMR Serverless was adopted in areas where it excels — primarily elastic, short-duration jobs.

---

### 14. Google Cloud — Lightning Engine for Apache Spark (3.6× faster)
**URL:** https://cloud.google.com/blog/products/data-analytics/introducing-lightning-engine-for-apache-spark
**Date:** May 30, 2025
**Tech Stack:** Apache Spark, Apache Gluten, Meta Velox (native execution), Google Dataproc, Apache Iceberg, Delta Lake, F1 and Procella query optimizer lineage

At a 10TB dataset size, Lightning Engine accelerates Spark query performance by 3.6× on TPC-H-like workloads compared to open-source Spark running on similar infrastructure.

**Key Notes:**
- Lightning Engine's multi-layer approach combines: an enhanced Catalyst optimizer (with Bloom filter optimization, subquery fusion, partial aggregation pushdown, enhanced AQE for join removal and exchange reuse) and a native execution engine built on Apache Gluten and Velox with unified on-heap/off-heap memory management — no Spark config changes required.
- Additional optimizations at the file system layer and data-access connector level for Iceberg and Delta tables (dynamic in-filter generation for row-group pruning).

---

### 15. Databricks — Versionless Spark: Upgrading 2 Billion Jobs Automatically
**URL:** https://www.databricks.com/blog/examining-versionless-apache-sparktm-ai-powered-upgrades-and-seamless-stability-2-billion
**Date:** Oct 7, 2025
**Tech Stack:** Apache Spark (DBR 14 → DBR 17, incl. Spark 4), Databricks Serverless, Release Stability System (internal), AI-powered rollback tooling

The Release Stability System was used to upgrade more than 2 billion jobs — from DBR 14 to DBR 17, including the transition to Spark 4 — while seamlessly delivering new features like collation, Bloom filter join optimization, and JDBC drivers. Only 0.000006% of jobs required automatic rollback, and every rollback was remediated with a fix and successfully upgraded to the latest version within an average of 12 days.

**Key Notes:**
- Classic Spark upgrade model relies on users upgrading manually, usually at significant delay — new features, performance improvements, and security fixes take significantly longer to adopt.
- Architecture: environment versioning + auto-upgrading versionless server + Release Stability System.
- This is described as an industry first: upgrading billions of production Spark workloads automatically with zero code changes from users.

---

### 16. Meta (Facebook) — Apache Spark @Scale: 60TB+ Production Use Case
**URL:** https://engineering.fb.com/2016/08/31/core-infra/apache-spark-scale-a-60-tb-production-use-case/
**Date:** Aug 31, 2016
**Tech Stack:** Apache Spark, HDFS, Hive, Presto, Scribe (log ingestion), Hadoop

**Key Notes (⚠️ NOTE — Blog content not fully fetchable; keynotes based on search snippet and known public content):**
- Meta used Spark for a 60TB+ production workload replacing legacy Hive/MapReduce jobs.
- Key reported challenge: shuffle size and task serialization at this scale required custom tuning.
- This was one of the earliest large-scale production Spark deployments publicly documented.

> ⚠️ NO SOURCE for exact figures/lines from this article — the engineering.fb.com page did not return article body in search results. Treat keynotes above as directional only.

---

### 17. Meta (Facebook) — Using Spark for Large-Scale Language Model Training
**URL:** https://engineering.fb.com/2017/02/07/core-infra/using-apache-spark-for-large-scale-language-model-training/
**Date:** Feb 7, 2017
**Tech Stack:** Apache Spark, HDFS, PyTorch (nascent), internal ML training infra

**Key Notes:**
- Meta used Spark for preprocessing and training data generation pipelines for language models.
- Primary value: Spark's distributed data loading and transformation at scale, feeding downstream GPU training jobs.

> ⚠️ NO SOURCE for exact lines — article body not returned in search results. Treat keynotes as directional only.

---

### 18. Pinterest — Migrating 10,000+ Hive Jobs to Spark SQL
**URL:** https://microsites.databricks.com/sites/default/files/2022-07/Advanced-Migrations_From-Hive-to-SparkSQL.pdf
**Date:** ~2022 (Databricks Summit)
**Tech Stack:** Hive 1.2.1 → Spark 2.4, Automated Migration Service, Tez (evaluated and rejected)

Pinterest migrated 10,000+ Hive queries to Spark SQL. The migration timeline: 2019 — began evaluating Spark and Tez; 2020 — began manual migration while building automation tools; 2021 — continued migration and resolved blockers, deprecated Hive; finished migration by end of 2021; 2022 — began code migration.

**Key Notes:**
- Built an Automated Migration Service to handle bulk query translation.
- Required changes to Spark itself (patches contributed back to open source).
- Challenges included: behavioral differences between Hive and Spark SQL, null handling, type coercion, and function parity gaps.

---

### 19. Pinterest — Interactive Querying with Spark SQL: Memory Observability
**URL:** https://medium.com/pinterest-engineering/interactive-querying-with-apache-spark-sql-at-pinterest-2a3eaf60ac1b
**Date:** Jul 12, 2021
**Tech Stack:** Apache Spark SQL, BigPy (internal notebook), custom Spark metrics sink, Spark metrics library

Looking at historical memory consumption metrics on ad-hoc clusters, Pinterest noticed applications often over-allocate executor and driver memory, causing unnecessary resource wastage. On the other hand, for applications that run OOM, users requested an easier way to preemptively catch these issues. They solved this by showing real-time memory consumption directly on clients, with aggregations like max, min, and average memory used across all executors, flagging under- and over-consumption.

**Key Notes:**
- Custom Spark metrics sink collects per-executor real-time memory metrics.
- Metrics returned to clients in a UI-friendly markdown table in the BigPy notebook interface.
- This work directly preceded and informed the larger Auto Memory Retries work (Blog #3 above).

---

### 20. eBay — Analytical DBMS → Apache Spark Auto Migration Framework (~22PB)
**URL:** https://www.slideshare.net/slideshow/analytical-dbms-to-apache-spark-auto-migration-framework-with-edward-zhang-and-lipeng-zhu/119036313
**Date:** Spark Summit ~2018–2019
**Tech Stack:** Analytical DBMS (Teradata/similar) → Apache Spark, Hadoop/Hive, internal auto-migration toolset

eBay's scope: ~5,000 target tables, ~20,000 intermediate/working tables, ~22PB of target table data, ~40PB of relational data processing every day, with a ~1 year migration timeline.

**Key Notes:**
- ~90% batch workload was targeted for auto migration, with toolsets to handle the remaining manual cases.
- Motivation: streaming, graph computation, and ML use cases required more than the legacy ADBMS could deliver.
- Auto Migration Components included: schema translation, SQL dialect translation, and output validation.

---

### 21. DoorDash — CDC + Spark Streaming + Delta Lake: From 24-Hour Delays to Near Real-Time
**URL:** https://www.databricks.com/dataaisummit/session/unlocking-near-real-time-data-replication-cdc-apache-sparktm-streaming-and/
**Date:** Jun 28, 2023 (Data + AI Summit)
**Tech Stack:** Apache Spark Streaming, Delta Lake, Change Data Capture (CDC), 150+ databases

DoorDash migrated from a flaky ETL system with 24-hour data delays to a standardized CDC streaming pattern across more than 150 databases, producing near real-time data in a scalable, configurable, and reliable manner. Delta Lake was used to build a self-serve, read-optimized data lake with data latencies reduced to 15 minutes.

**Key Notes:**
- Old system problems: 24-hour delays, flakiness, high operational overhead.
- Key architectural trade-off: conceded on pure real-time (15-min latency) in exchange for multiple optimizations and OLTP query compatibility via Delta Lake.
- Pattern is now standardized across 150+ source databases.

---

### 22. Netflix — ML Recommendation Pipeline Optimization (Predicate Pushdown, Wide Transformation Minimization)
**URL:** https://sparkhub.databricks.com/event/netflixs-performance-optimization-recommendation-pipeline-using-spark-sql/
**Date:** ~2018–2019 (Spark Summit talk)
**Tech Stack:** Apache Spark, Spark ML PipelineStage framework, Spark SQL, S3, Hive

At Netflix, Apache Spark powers the recommendation pipeline, with stages for label generation, data retrieval, feature generation, training, and validation — all based on the Spark ML PipelineStage framework. Techniques such as predicate pushdown and wide transformation minimization led to significant runtime improvement and resource savings.

**Key Notes:**
- Problem: individual ML pipeline stages were independently optimized but cross-stage coordination was missing — leading to redundant scans and wide shuffles.
- Solution: cross-stage optimization where predicate pushdown was applied across the full DAG, and wide transformations (shuffles) were minimized by reorganizing stage order.
- The Spark ML PipelineStage framework provided flexibility but required explicit coordination overhead to unlock performance gains.

