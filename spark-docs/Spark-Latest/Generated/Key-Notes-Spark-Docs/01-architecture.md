# 01 — Spark Architecture & Execution Model

> The runtime layout of a Spark application: driver, cluster manager, executors. Every quote below is from Spark 4.1.1 documentation only.

## Runtime layout

![Spark architecture](./01-architecture.svg)

### What runs where

From **cluster-overview.html**:

> "Spark applications run as independent sets of processes on a cluster, coordinated by the `SparkContext` object in your main program (called the *driver program*)."

> "Specifically, to run on a cluster, the SparkContext can connect to several types of *cluster managers* (either Spark's own standalone cluster manager, YARN or Kubernetes), which allocate resources across applications. Once connected, Spark acquires *executors* on nodes in the cluster, which are processes that run computations and store data for your application. Next, it sends your application code (defined by JAR or Python files passed to SparkContext) to the executors. Finally, SparkContext sends *tasks* to the executors to run."

### Architectural notes Spark calls out

From **cluster-overview.html**, verbatim:

> "1. Each application gets its own executor processes, which stay up for the duration of the whole application and run tasks in multiple threads. This has the benefit of isolating applications from each other, on both the scheduling side (each driver schedules its own tasks) and executor side (tasks from different applications run in different JVMs). However, it also means that data cannot be shared across different Spark applications (instances of SparkContext) without writing it to an external storage system."

> "2. Spark is agnostic to the underlying cluster manager. As long as it can acquire executor processes, and these communicate with each other, it is relatively easy to run it even on a cluster manager that also supports other applications (e.g. YARN/Kubernetes)."

> "3. The driver program must listen for and accept incoming connections from its executors throughout its lifetime (e.g., see spark.driver.port in the network config section). As such, the driver program must be network addressable from the worker nodes."

> "4. Because the driver schedules tasks on the cluster, it should be run close to the worker nodes, preferably on the same local area network. If you'd like to send requests to the cluster remotely, it's better to open an RPC to the driver and have it submit operations from nearby than to run a driver far away from the worker nodes."

### Glossary (verbatim from cluster-overview.html)

| Term | Meaning (verbatim) |
| --- | --- |
| **Application** | "User program built on Spark. Consists of a driver program and executors on the cluster." |
| **Application jar** | "A jar containing the user's Spark application." |
| **Driver program** | "The process running the main() function of the application and creating the SparkContext" |
| **Cluster manager** | "An external service for acquiring resources on the cluster (e.g. standalone manager, YARN, Kubernetes)" |
| **Deploy mode** | "Distinguishes where the driver process runs. In 'cluster' mode, the framework launches the driver inside of the cluster. In 'client' mode, the submitter launches the driver outside of the cluster." |
| **Worker node** | "Any node that can run application code in the cluster" |
| **Executor** | "A process launched for an application on a worker node, that runs tasks and keeps data in memory or disk storage across them. Each application has its own executors." |
| **Task** | "A unit of work that will be sent to one executor" |
| **Job** | "A parallel computation consisting of multiple tasks that gets spawned in response to a Spark action (e.g. save, collect); you'll see this term used in the driver's logs." |
| **Stage** | "Each job gets divided into smaller sets of tasks called *stages* that depend on each other (similar to the map and reduce stages in MapReduce); you'll see this term used in the driver's logs." |

### Cluster managers supported

From **cluster-overview.html**:

> "The system currently supports several cluster managers:
> - **Standalone** – a simple cluster manager included with Spark that makes it easy to set up a cluster.
> - **Hadoop YARN** – the resource manager in Hadoop 3.
> - **Kubernetes** – an open-source system for automating deployment, scaling, and management of containerized applications."

## Execution hierarchy

![Execution hierarchy](./03-execution-hierarchy.svg)

```
Application  (1 SparkContext)
└── Job        (1 per action)
    └── Stage  (1 per shuffle boundary; "similar to the map and reduce stages in MapReduce")
        └── Task  (1 per partition; "A unit of work that will be sent to one executor")
```

### Lazy evaluation and stages

From **rdd-programming-guide.html**:

> "All transformations in Spark are *lazy*, in that they do not compute their results right away. Instead, they just remember the transformations applied to some base dataset (e.g. a file). The transformations are only computed when an action requires a result to be returned to the driver program. This design enables Spark to run more efficiently. For example, we can realize that a dataset created through `map` will be used in a `reduce` and return only the result of the `reduce` to the driver, rather than the larger mapped dataset."

> "At this point Spark breaks the computation into tasks to run on separate machines, and each machine runs both its part of the map and a local reduction, returning only its answer to the driver program."

### One task per partition

From **rdd-programming-guide.html**:

> "Spark will run one task for each partition of the cluster. Typically you want 2-4 partitions for each CPU in your cluster."

From **tuning.html** ("Level of Parallelism"):

> "In general, we recommend 2-3 tasks per CPU core in your cluster."

<div style="background-color: #FFFDE7; border-left: 6px solid #FDD835; padding: 15px; margin: 10px 0; border-radius: 4px; color: #5D4037;">
  <strong style="color: #F57F17;">⚠️ IMPORTANT NOTE — apparent inconsistency in the docs</strong><br>
  <code>rdd-programming-guide.html</code> says <i>"2-4 partitions for each CPU"</i> while <code>tuning.html</code> says <i>"2-3 tasks per CPU core"</i>. Both are verbatim from the Spark 4.1.1 docs — quote whichever is closer to the question you're asked.
</div>

### How partitions are sized from input files

From **rdd-programming-guide.html**:

> "By default, Spark creates one partition for each block of the file (blocks being 128MB by default in HDFS), but you can also ask for a higher number of partitions by passing a larger value. Note that you cannot have fewer partitions than blocks."

From **sql-performance-tuning.html**:

> `spark.sql.files.maxPartitionBytes` default: **134217728 (128 MB)**. "The maximum number of bytes to pack into a single partition when reading files. This configuration is effective only when using file-based sources such as Parquet, JSON and ORC."

## Configuration: driver and executor

From **configuration.html** ("Application Properties"):

| Property | Default | Verbatim meaning |
| --- | --- | --- |
| `spark.driver.cores` | `1` | "Number of cores to use for the driver process, only in cluster mode." |
| `spark.driver.memory` | `1g` | "Amount of memory to use for the driver process, i.e. where SparkContext is initialized…" |
| `spark.driver.maxResultSize` | `1g` | "Limit of total size of serialized results of all partitions for each Spark action (e.g. collect) in bytes. Should be at least 1M, or 0 for unlimited. Jobs will be aborted if the total size is above this limit." |
| `spark.driver.memoryOverheadFactor` | `0.10` | "Fraction of driver memory to be allocated as additional non-heap memory… This value defaults to 0.10 except for Kubernetes non-JVM jobs, which defaults to 0.40." (since 3.3) |
| `spark.driver.minMemoryOverhead` | `384m` | (since 4.0) "The minimum amount of non-heap memory to be allocated per driver process in cluster mode" |
| `spark.executor.memory` | `1g` | "Amount of memory to use per executor process…" |
| `spark.executor.cores` | `1` (YARN); all available on the worker (standalone) | "The number of cores to use on each executor." |
| `spark.executor.memoryOverheadFactor` | `0.10` | (since 3.3) "Fraction of executor memory to be allocated as additional non-heap memory…" |
| `spark.executor.minMemoryOverhead` | `384m` | (since 4.0) |
| `spark.local.dir` | `/tmp` | "Directory to use for 'scratch' space in Spark, including map output files and RDDs that get stored on disk. This should be on a fast, local disk in your system." |

## Fault tolerance

From **configuration.html** ("Scheduling"):

> `spark.task.maxFailures` default: **4**. "Number of continuous failures of any particular task before giving up on the job. The total number of failures spread across different tasks will not cause the job to fail; a particular task has to fail this number of attempts continuously. If any attempt succeeds, the failure count for the task will be reset. Should be greater than or equal to 1. Number of allowed retries = this value - 1."

> `spark.stage.maxConsecutiveAttempts` default: **4**. "Number of consecutive stage attempts allowed before a stage is aborted."

> `spark.executor.maxNumFailures` default: `numExecutors * 2, with minimum of 3`. (since 3.5) "The maximum number of executor failures before failing the application. This configuration only takes effect on YARN and Kubernetes."

### Speculative execution

From **configuration.html**:

> `spark.speculation` default: **false**. "If set to 'true', performs speculative execution of tasks. This means if one or more tasks are running slowly in a stage, they will be re-launched."

> `spark.speculation.multiplier` default: **3**. "How many times slower a task is than the median to be considered for speculation."

> `spark.speculation.quantile` default: **0.9**. "Fraction of tasks which must be complete before speculation is enabled for a particular stage."

> `spark.speculation.minTaskRuntime` default: **100ms**. "Minimum amount of time a task runs before being considered for speculation. This can be used to avoid launching speculative copies of tasks that are very short."

## Data locality

From **tuning.html** ("Data Locality"):

> "Data locality is how close data is to the code processing it. There are several levels of locality based on the data's current location. In order from closest to farthest:
> - `PROCESS_LOCAL` data is in the same JVM as the running code. This is the best locality possible.
> - `NODE_LOCAL` data is on the same node. Examples might be in HDFS on the same node, or in another executor on the same node. This is a little slower than PROCESS_LOCAL because the data has to travel between processes.
> - `NO_PREF` data is accessed equally quickly from anywhere and has no locality preference.
> - `RACK_LOCAL` data is on the same rack of servers. Data is on a different server on the same rack so needs to be sent over the network, typically through a single switch.
> - `ANY` data is elsewhere on the network and not in the same rack."

> "What Spark typically does is wait a bit in the hopes that a busy CPU frees up. Once that timeout expires, it starts moving the data from far away to the free CPU. The wait timeout for fallback between each level can be configured individually or all together in one parameter; see the `spark.locality` parameters on the configuration page for details. You should increase these settings if your tasks are long and see poor locality, but the default usually works well."

`spark.locality.wait` default: **3s** (configuration.html, Scheduling).

## Dynamic allocation

From **configuration.html** ("Dynamic Allocation"):

> `spark.dynamicAllocation.enabled` default: **false**. "Whether to use dynamic resource allocation, which scales the number of executors registered with this application up and down based on the workload. This requires one of the following conditions: 1) enabling external shuffle service through `spark.shuffle.service.enabled`, or 2) enabling shuffle tracking through `spark.dynamicAllocation.shuffleTracking.enabled`, or 3) enabling shuffle blocks decommission through `spark.decommission.enabled` and `spark.storage.decommission.shuffleBlocks.enabled`, or 4) (Experimental) configuring `spark.shuffle.sort.io.plugin.class` to use a custom ShuffleDataIO…"

| Property | Default |
| --- | --- |
| `spark.dynamicAllocation.minExecutors` | `0` |
| `spark.dynamicAllocation.maxExecutors` | `infinity` |
| `spark.dynamicAllocation.executorIdleTimeout` | `60s` |
| `spark.dynamicAllocation.cachedExecutorIdleTimeout` | `infinity` |
| `spark.dynamicAllocation.schedulerBacklogTimeout` | `1s` |
| `spark.dynamicAllocation.shuffleTracking.enabled` | `true` (since 3.0) |

## References

All from `https://spark.apache.org/docs/latest/`:

- `cluster-overview.html` — components, glossary, cluster manager types
- `rdd-programming-guide.html` — lazy evaluation, 1 task per partition
- `tuning.html` — 2-3 tasks per core, data locality
- `configuration.html` — application properties, scheduling, dynamic allocation defaults
- `sql-performance-tuning.html` — `spark.sql.files.maxPartitionBytes`
