# 04 — Debug Playbook (Spark UI)

> Where to look and what each metric means. Everything below is from Spark 4.1.1 documentation only.

## Decision tree

![Debug tree](./05-debug-tree.svg)

## The UI tabs — verbatim from web-ui.html

### Jobs tab

> "The Jobs tab displays a summary page of all jobs in the Spark application and a details page for each job. The summary page shows high-level information, such as the status, duration, and progress of all jobs and the overall event timeline. When you click on a job on the summary page, you see the details page for that job. The details page further shows the event timeline, DAG visualization, and all stages of the job."

The Jobs tab summary shows:
> "User: Current Spark user; Started At: The startup time of Spark application; Total uptime: Time since Spark application started; Scheduling mode: …; Number of jobs per status: Active, Completed, Failed"

The Jobs detail page shows, per stage:
> "- Stage ID
> - Description of the stage
> - Submitted timestamp
> - Duration of the stage
> - Tasks progress bar
> - Input: Bytes read from storage in this stage
> - Output: Bytes written in storage in this stage
> - Shuffle read: Total shuffle bytes and records read, includes both data read locally and data read from remote executors
> - Shuffle write: Bytes and records written to disk in order to be read by a shuffle in a future stage"

### Stages tab

> "The Stages tab displays a summary page that shows the current state of all stages of all jobs in the Spark application. At the beginning of the page is the summary with the count of all stages by status (active, pending, completed, skipped, and failed)"

### Stage detail page

> "The stage detail page begins with information like total time across all tasks, Locality level summary, Shuffle Read Size / Records and Associated Job IDs."

> "There is also a visual representation of the directed acyclic graph (DAG) of this stage, where vertices represent the RDDs or DataFrames and the edges represent an operation to be applied. Nodes are grouped by operation scope in the DAG visualization and labelled with the operation scope name (BatchScan, WholeStageCodegen, Exchange, etc). Notably, Whole Stage Code Generation operations are also annotated with the code generation id. For stages belonging to Spark DataFrame or SQL execution, this allows to cross-reference Stage execution details to the relevant details in the Web-UI SQL Tab page where SQL plan graphs and execution plans are reported."

### Summary Metrics row (this is the key debug tool)

From the same page, the per-task metrics shown:

> "- **Tasks deserialization time**
> - **Duration of tasks**.
> - **GC time** is the total JVM garbage collection time.
> - **Result serialization time** is the time spent serializing the task result on an executor before sending it back to the driver.
> - **Getting result time** is the time that the driver spends fetching task results from workers.
> - **Scheduler delay** is the time the task waits to be scheduled for execution.
> - **Peak execution memory** is the maximum memory used by the internal data structures created during shuffles, aggregations and joins.
> - **Shuffle Read Size / Records**. Total shuffle bytes read, includes both data read locally and data read from remote executors.
> - **Shuffle Read Fetch Wait Time** is the time that tasks spent blocked waiting for shuffle data to be read from remote machines.
> - **Shuffle Remote Reads** is the total shuffle bytes read from remote executors.
> - **Shuffle Write Time** is the time that tasks spent writing shuffle data.
> - **Shuffle spill (memory)** is the size of the deserialized form of the shuffled data in memory.
> - **Shuffle spill (disk)** is the size of the serialized form of the data on disk."

> "Aggregated metrics by executor show the same information aggregated by executor."

### Storage tab

> "The Storage tab displays the persisted RDDs and DataFrames, if any, in the application. The summary page shows the storage levels, sizes and partitions of all RDDs, and the details page shows the sizes and using executors for all partitions in an RDD or DataFrame."

### Environment tab

> "The Environment tab displays the values for the different environment and configuration variables, including JVM, Spark, and system properties."

> "This environment page has five parts. It is a useful place to check whether your properties have been set correctly. The first part 'Runtime Information' simply contains the runtime properties like versions of Java and Scala. The second part 'Spark Properties' lists the application properties like 'spark.app.name' and 'spark.driver.memory'."

### Executors tab

> "The Executors tab displays summary information about the executors that were created for the application, including memory and disk usage and task and shuffle information. The Storage Memory column shows the amount of memory used and reserved for caching data."

> "The Executors tab provides not only resource information (amount of memory, disk, and cores used by each executor) but also performance information (GC time and shuffle information)."

### SQL tab

> "If the application executes Spark SQL queries, the SQL tab displays information, such as the duration, jobs, and physical and logical plans for the queries."

> "The query details page displays information about the query execution time, its duration, the list of associated jobs, and the query execution DAG. The first block 'WholeStageCodegen (1)' compiles multiple operators ('LocalTableScan' and 'HashAggregate') together into a single Java function to improve performance, and metrics like number of rows and spill size are listed in the block. The annotation '(1)' in the block name is the code generation id. The second block 'Exchange' shows the metrics on the shuffle exchange, including number of written shuffle records, total data size, etc."

> "Clicking the 'Details' link on the bottom displays the logical plans and the physical plan, which illustrate how Spark parses, analyzes, optimizes and performs the query. Steps in the physical plan subject to whole stage code generation optimization, are prefixed by a star followed by the code generation id, for example: '*(1) LocalTableScan'"

### SQL metrics — the per-operator metrics in the SQL tab

From **web-ui.html** ("SQL metrics"):

| SQL metric | Meaning (verbatim) | Operators |
| --- | --- | --- |
| `number of output rows` | "the number of output rows of the operator" | Aggregate operators, Join operators, Sample, Range, Scan operators, Filter, etc. |
| `data size` | "the size of broadcast/shuffled/collected data of the operator" | BroadcastExchange, ShuffleExchange, Subquery |
| `time to collect` | "the time spent on collecting data" | BroadcastExchange, Subquery |
| `scan time` | "the time spent on scanning data" | ColumnarBatchScan, FileSourceScan |
| `shuffle bytes written` | "the number of bytes written" | CollectLimit, TakeOrderedAndProject, ShuffleExchange |
| `shuffle records written` | "the number of records written" | CollectLimit, TakeOrderedAndProject, ShuffleExchange |
| `shuffle write time` | "the time spent on shuffle writing" | CollectLimit, TakeOrderedAndProject, ShuffleExchange |
| `remote blocks read` | "the number of blocks read remotely" | CollectLimit, TakeOrderedAndProject, ShuffleExchange |
| `remote bytes read` | "the number of bytes read remotely" | CollectLimit, TakeOrderedAndProject, ShuffleExchange |
| `local blocks read` | "the number of blocks read locally" | CollectLimit, TakeOrderedAndProject, ShuffleExchange |
| `fetch wait time` | "the time spent on fetching data (local and remote)" | CollectLimit, TakeOrderedAndProject, ShuffleExchange |
| `sort time` | "the time spent on sorting" | Sort |
| `peak memory` | "the peak memory usage in the operator" | Sort, HashAggregate |
| `spill size` | "number of bytes spilled to disk from memory in the operator" | Sort, HashAggregate |
| `data size of build side` | "the size of built hash map" | ShuffledHashJoin |
| `time to build hash map` | "the time spent on building hash map" | ShuffledHashJoin |

## Symptom → cause → remedy matrix (every remedy sourced from Spark 4.1.1 docs)

| Symptom in UI | Likely cause (per Spark docs) | Remedy (with source) |
| --- | --- | --- |
| `Spill (Disk) > 0` on many tasks | Working set per task too large | Increase level of parallelism. *tuning.html: "Sometimes, you will get an OutOfMemoryError not because your RDDs don't fit in memory, but because the working set of one of your tasks, such as one of the reduce tasks in `groupByKey`, was too large… The simplest fix here is to increase the level of parallelism, so that each task's input set is smaller."* |
| Few very long tasks vs many short ones in same stage | Skewed shuffle partition | AQE skew join handles this. *sql-performance-tuning.html: "This feature dynamically handles skew in sort-merge join by splitting (and replicating if needed) skewed tasks into roughly evenly sized tasks."* Defaults: factor 5.0, threshold 256 MB. |
| Many tasks with very short duration | Too many post-shuffle partitions | Enable AQE coalesce (default true since 3.2). *sql-performance-tuning.html: "Spark will coalesce contiguous shuffle partitions according to the target size."* |
| High GC time per task | Object churn or oversized old gen | Try serialized caching first. *tuning.html: "Before trying other techniques, the first thing to try if GC is a problem is to use serialized caching."* |
| OOM in reduce phase only | Hash table for grouping is too large | "increase the level of parallelism, so that each task's input set is smaller" — *tuning.html*. |
| Driver OOM during `collect()` / `take()` | Result set bigger than `spark.driver.maxResultSize` (default 1g) | Either raise the limit or use a different action. *configuration.html: "Should be at least 1M, or 0 for unlimited. Jobs will be aborted if the total size is above this limit. Having a high limit may cause out-of-memory errors in driver."* |
| Driver memory blows up sending large closure | Large captured object in closure | Convert to broadcast variable. *tuning.html: "tasks larger than about 20 KiB are probably worth optimizing."* |
| Executors lost; stages retried | Executor failure → shuffle files lost | Enable external shuffle service. *configuration.html: "This service preserves the shuffle files written by executors e.g. so that executors can be safely removed, or so that shuffle fetches can continue in the event of executor failure."* |
| SQL plan shows SortMergeJoin where one side is tiny | Stats stale; broadcast not chosen | Use `BROADCAST` hint, or let AQE convert at runtime. *sql-performance-tuning.html: "AQE converts sort-merge join to broadcast hash join when the runtime statistics of any join side are smaller than the adaptive broadcast hash join threshold."* |
| Long directory listing time at job start (e.g. S3 partitions) | Sequential listing | *tuning.html: "Sometimes you may also need to increase directory listing parallelism when job input has large number of directories, otherwise the process could take a very long time, especially when against object store like S3. If your job works on RDD with Hadoop input formats… the parallelism is controlled via `spark.hadoop.mapreduce.input.fileinputformat.list-status.num-threads` (currently default is 1). For Spark SQL with file-based data sources, you can tune `spark.sql.sources.parallelPartitionDiscovery.threshold` and `spark.sql.sources.parallelPartitionDiscovery.parallelism`."* |

## Driver OOM during `collect()` — verbatim warning

From **configuration.html**:

> `spark.driver.maxResultSize` default: **1g**. "Limit of total size of serialized results of all partitions for each Spark action (e.g. collect) in bytes. Should be at least 1M, or 0 for unlimited. Jobs will be aborted if the total size is above this limit. Having a high limit may cause out-of-memory errors in driver (depends on `spark.driver.memory` and memory overhead of objects in JVM). Setting a proper limit can protect the driver from out-of-memory errors."

From **tuning.html** ("Broadcasting Large Variables"):

> "Using the broadcast functionality available in `SparkContext` can greatly reduce the size of each serialized task, and the cost of launching a job over a cluster. If your tasks use any large object from the driver program inside of them (e.g. a static lookup table), consider turning it into a broadcast variable. Spark prints the serialized size of each task on the master, so you can look at that to decide whether your tasks are too large; in general, **tasks larger than about 20 KiB are probably worth optimizing.**"

## How to collect GC logs

From **tuning.html**:

> "The first step in GC tuning is to collect statistics on how frequently garbage collection occurs and the amount of time spent GC. This can be done by adding `-verbose:gc -XX:+PrintGCDetails -XX:+PrintGCTimeStamps` to the Java options. (See the configuration guide for info on passing Java options to Spark jobs.) Next time your Spark job is run, you will see messages printed in the worker's logs each time a garbage collection occurs. Note these logs will be on your cluster's worker nodes (in the `stdout` files in their work directories), *not* on your driver program."

> "GC tuning flags for executors can be specified by setting `spark.executor.defaultJavaOptions` or `spark.executor.extraJavaOptions` in a job's configuration."

## Useful UI/server config

From **configuration.html** ("Spark UI"):

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.ui.port` | `4040` | "Port for your application's dashboard, which shows memory and workload data." |
| `spark.eventLog.enabled` | `false` | "Whether to log Spark events, useful for reconstructing the Web UI after the application has finished." |
| `spark.eventLog.dir` | `file:///tmp/spark-events` | "Base directory in which Spark events are logged, if `spark.eventLog.enabled` is true." |
| `spark.eventLog.rolling.enabled` | `true` (since 3.0) | "Whether rolling over event log files is enabled." |
| `spark.eventLog.rolling.maxFileSize` | `128m` | "specifies the max size of event log file before it's rolled over." |
| `spark.ui.prometheus.enabled` | `true` (since 3.0) | "Expose executor metrics at `/metrics/executors/prometheus` at driver web page." |
| `spark.ui.threadDumpsEnabled` | `true` | "Whether to show a link for executor thread dumps in Stages and Executor pages." |
| `spark.ui.threadDump.flamegraphEnabled` | `true` (since 4.0) | "Whether to render the Flamegraph for executor thread dumps." |
| `spark.ui.heapHistogramEnabled` | `true` (since 3.5) | "Whether to show a link for executor heap histogram in Executor page." |
| `spark.ui.retainedJobs` | `1000` | |
| `spark.ui.retainedStages` | `1000` | |
| `spark.ui.retainedTasks` | `100000` | |
| `spark.ui.timelineEnabled` | `true` (since 3.4) | "Whether to display event timeline data on UI pages." |

## References

All from `https://spark.apache.org/docs/latest/`:

- `web-ui.html` — every tab description, every Summary Metric, the entire SQL metrics table
- `tuning.html` — Memory Usage of Reduce Tasks, Broadcasting Large Variables, GC logging flags, parallel listing on input paths
- `configuration.html` — `spark.driver.maxResultSize`, `spark.shuffle.service.enabled`, all Spark UI defaults
- `sql-performance-tuning.html` — AQE coalesce/skew quotes used as remedies
