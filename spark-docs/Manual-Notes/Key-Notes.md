**> Notes are from the Books**
> - 1. Spark The Definitive Guide-First-Edition-Notes
> - 2. Learning Spark - lightning-fast data analytics [2020 -- Jules S. Damji, Brooke Wenig, Tathagata Das, Denny Lee -- ( WeLib.org ) copy.pdf

# Book-1
## Spark Shuffle:
- Spark always executes shuffles by **first** having 
   the “source” tasks (those sending data)
    **write shuffle files to their local disks** 
      during their execution stage.
- **Then**, the stage that does **the grouping and reduction**
    **launches** and 
     **runs tasks** that fetch their corresponding records
      from each shuffle file and
       performs that computation
        (e.g., fetches and processes the data for a specific range of keys).
- **Saving the shuffle files to disk** lets Spark **run this stage later** in time
   than the source stage (e.g., if there are **not enough executors to run** both at the same time), 
    and also lets the engine **re-launch** reduce tasks **on failure** 
     without rerunning all the input tasks.

- ![img.png](Shuffle-Persist.png)


## others
> To enable the fair scheduler, set the `spark.scheduler.mode` property to `FAIR` when configuring a SparkContext.

> Without any intervention, newly submitted jobs go into a **default** pool, 
> but **jobs pools can be set** by adding the spark.scheduler.pool local property to the SparkContext
>  `sc.setLocalProperty("spark.scheduler.pool", "pool1")`  

> Directed Acyclic Graph (DAG)

## Issues - Signs - Treatment
### Spark Jobs Not Starting
**Signs and symptoms**
- Spark jobs don’t start.
- The Spark UI doesn’t show any nodes on the cluster except the driver. 
- The Spark UI seems to be reporting incorrect information.
**Remedies**
- network issue / cluster issue
- resource demand not correct

### Errors Before Execution
**Signs and symptoms**
- Commands don’t run at all and output large error messages.
- You check the Spark UI and no jobs, stages, or tasks seem to run.
**Remedies**
- look at the error returned by Spark to confirm that there isn’t an issue in your code
- cluster has the network connectivity that you expect between your driver, your workers, and the storage system you are using.
- libraries or classpaths that are causing the wrong version of a library to be loaded for accessing storage
  - Try simplifying your application until you get a smaller version that reproduces the issue 

### Errors During Execution

### Slow Tasks or Stragglers

### Slow Aggregations

### Slow Joins

### Slow Reads and Writes

### Driver OutOfMemoryError or Driver Unresponsive

### Executor OutOfMemoryError or Executor Unresponsive

### Unexpected Nulls in Results

### No Space Left on Disk Errors

### Serialization Errors


## Performance Tuning

### Scala versus Java versus Python versus R

### DataFrames versus SQL versus Datasets versus RDDs

### Object Serialization in RDDs
- use Kryo

### resources
- dynamicAllocation
- FAIR policy
- dedicated pools

### Data at Rest
- splittable file types & compressions; so chunck can be read in parallel.
- favor structured, binary types to store your data
- i.e parquet instead csv
- **Table partitioning**
  - Spark to skip many irrelevant files when it only requires data with a specific range of keys.
  - if you partition at too fine a granularity, it can result in many small files,
- **Bucketing**
- **The number of files**
  - too many small files
    - listing & fetching of files
    - overhead of file open/close
  - Having fewer large files eases the pain off the scheduler but it will also make tasks run longer

### Data locality

### Statistics collection

### Shuffle Configurations

### Memory Pressure and Garbage Collection

### Parallelism
- to speed up a specific stage is to increase the degree of parallelism

### Improved Filtering

### Repartitioning and Coalescing

### Caching
- will store as many of the partitions read in memory across Spark executors as memory allows
- To access a large data set repeatedly for queries or transformations.
- Avoid: DataFrames that are too big to fit in memory

### Joins
#### Broadcast Hash Join
#### Shuffle Sort Merge Join
- this join scheme has two phases: a sort phase followed by a merge phase

##### BucketBy
- it can remove shuffle stage itslef.

### Aggregations

### Broadcast Variables


# Book-2

> - When **Datasets** are passed to higher-order functions such as filter(), map(), or flatMap() 
>   - that take lambdas and functional arguments, 
>  - there is a **cost associated with deserializing** from Spark’s internal Tungsten format into the JVM object.
> - **DSL expressions** in your queries and avoid excessive use of lambdas as anonymous functions as arguments to higher-order functions. 

## Book configs recommended values
```properties
    spark.dynamicAllocation.enabled true
    spark.dynamicAllocation.minExecutors 2
    spark.dynamicAllocation.schedulerBacklogTimeout 1m
    spark.dynamicAllocation.maxExecutors 20
    spark.dynamicAllocation.executorIdleTimeout 2min
```

### Configuring Spark executors’ memory and the shuffle service
> Execution memory is used for Spark shuffles, joins, sorts, and aggregations

> Storage memory is primarily used for caching
 
> During map and shuffle operations, Spark writes to and reads from the local disk’s shuffle files, 
> so there is heavy I/O activity
 
> Tuning the shuffle service running on each executor can also aid 
> in increasing overall performance for large Spark workloads.

```text
Spark configurations to tweak for I/O during map and shuffle operations

spark.driver.memory
- Default is 1g (1 GB). This is the amount of memory allocated to the Spark driver to receive data from executors. This is often changed during spark- submit with --driver-memory.
spark.shuffle.file.buffer
- Only change this if you expect the driver to receive large amounts of data back from operations like collect(), or if you run out of driver memory. Default is 32 KB. Recommended is 1 MB. This allows Spark to do more buffering before writing final map results to disk.
spark.file.transferTo
- Default istrue. Setting it tofalsewill force Spark to use the file buffer to transfer files before finally writing to disk; this will decrease the I/O activity.
spark.shuffle.unsafe.file.output.buffer
- Default is 32 KB. This controls the amount of buffering possible when merging files during shuffle operations. In general, large values (e.g., 1 MB) are more appropriate for larger workloads, whereas the default can work for smaller workloads.
spark.io.compression.lz4.blockSize
- Default is 32 KB. Increase to 512 KB. You can decrease the size of the shuffle file by increasing the compressed size of the block.
spark.shuffle.service.index.cache.size
- Default is 100m. Cache entries are limited to the specified memory footprint in byte.
spark.shuffle.registration.timeout
- Default is 5000 ms. Increase to 120000 ms. Default is 3. Increase to 5 if needed.
spark.shuffle.registration.maxAttempts
- Default is 3. Increase to 5 if needed.
```

> To optimize resource utilization and maximize parallelism, 
> the ideal is **at least as many partitions** as there are **cores on the executor**

> - Data on disk is laid out in **chunks** or **contiguous file blocks**, depending on the store
> - A **contiguous collection of these block**s constitutes a **partition**.
> - The size of a partition in Spark is dictated by `spark.sql.files.maxPartitionBytes`. The default is `128 MB`

> - The shuffle will spill results to executors’ local disks
> - `spark.local.directory`
>  - **Having performant SSD disks** for this operation will boost the performance.

> Each execution is considered as a **micro-batch**, and 
> the **partial intermediate result** that is communicated between the executions is called the 
> **streaming “state.”**
 
> A streaming query having only stateless operations supports the append and update output modes,
> as for complete code, it's not going to keep any previous batch state

>  stateful transformation: DataFrame.groupBy().count(), 
> which generates a running count of the number of records received since the beginning of the query. 
> In every micro-batch, the incremental plan adds the count of new records to the previous count generated by the previous micro-batch. 
> **This partial count communicated between plans is the state.** 
> This state is maintained **in the memory of the Spark executors and is checkpointed**

> Types of stateful operations:
> - Managed stateful operations
>   - automatically identify and clean up old state
>   - Streaming aggregations
>   - Stream–stream joins
>   - Streaming deduplication
> - UnManaged stateful operations
>   - let you define your own custom state cleanup logic
>   - MapGroupsWithState, FlatMapGroupsWithState


## Streaming Joins 
### Stream–Static Joins
- Stream–static joins are stateless operations, and therefore do not require any kind of watermarking.

### Stream–Stream Joins
- At any point in time, the view of either Dataset is incomplete,
- Structured Streaming accounts for such delays by buffering the input data from both sides as the streaming state, and continuously checking for matches as new data is received. 

#### Inner joins with optional watermarking
- if no time contrains or watermark, until a match is found, the keys stays in buffer.
  - at the risk of potentially unbounded state
- The engine will buffer all clicks and impressions as state, and will generate a matching impression-and-click as soon as a received click matches a buffered impression

#### Outer joins with watermarking
- the watermark delay and event-time constraints are must for outer joins. 
- This is because for generating the NULL results, 
  - the engine must know when an event is not going to match with anything else in the future.
- the outer NULL results will be generated with a delay as the engine has to wait for a while to ensure that there neither were nor would be any matches. 
  - This delay is the maximum buffering time 


### Streaming has different performance tip
#### Partitions
- the number of shuffle partitions usually needs to be set **much lower than for most batch queries**
  - dividing the computation too much 
    - increases overheads and 
    - reduces throughput. 
- Furthermore, **shuffles** due to stateful operations have significantly **higher** **task overheads due to checkpointing**. 
- Hence, **for streaming queries** 
    - with **stateful** operations and 
    - trigger intervals of a few seconds to minutes, 
      - it is recommended to tune the number of shuffle partitions 
        - from the default value of 200 
        - to **at most two to three times the number of allocated cores.**

#### Setting source rate limits for stability
- it’s possible that sudden surges in data rates.
- Setting limits in supported sources (e.g., Kafka and files) prevents 
  - a query from consuming too much data in a single micro-batch.


---
#### Below is from AI:
#### Kafka Source Rate Limits

| Config | Type | Default | Notes |
|---|---|---|---|
| `maxOffsetsPerTrigger` | `long` | none | Hard upper bound — total offsets across all partitions per batch |
| `minOffsetsPerTrigger` | `long` | none | Skip batch if fewer offsets available. Spark 3.2+ |
| `maxTriggerDelay` | duration | `15m` | Force-fire even if `minOffsetsPerTrigger` not met. Requires `minOffsetsPerTrigger` |
| `minPartitions` | `int` | none | Floor on Spark task count — splits large Kafka partitions |
| `maxRecordsPerPartition` | `long` | none | Per-Spark-partition record cap — splits Kafka partitions further |

```scala
spark.readStream.format("kafka")
  .option("maxOffsetsPerTrigger",  50000)
  .option("minOffsetsPerTrigger",  10000)
  .option("maxTriggerDelay",       "5m")
  .option("maxRecordsPerPartition", 5000)
```

- ⚠️ WAL caveat on restart: when you change maxOffsetsPerTrigger and restart a stream, the latest offset of the last active batch is stored in the Write Ahead Log (WAL) — Spark Streaming will use the existing offset from WAL for the first batch after restart, so the new rate limit does not take effect immediately on the very first batch. slideshare

- ⚠️ trigger(availableNow=true) does NOT respect maxOffsetsPerTrigger: availableNow or once triggers don't respect maxFilesPerTrigger or maxOffsetsPerTrigger.

---

#### File Source Rate Limits

| Config | Auto Loader alias | Default | Nature |
|---|---|---|---|
| `maxFilesPerTrigger` | `cloudFiles.maxFilesPerTrigger` | none (Delta/AutoLoader: 1000) | Hard cap on file count |
| `maxBytesPerTrigger` | `cloudFiles.maxBytesPerTrigger` | none | Soft cap on data volume |

When both set — **whichever limit is hit first wins**.

```scala
spark.readStream.format("json")   // or delta, parquet, csv …
  .option("maxFilesPerTrigger",  200)
  .option("maxBytesPerTrigger",  "1g")   // soft — may overshoot by 1 file
```
#### End of AI Generated.

### DeDuplication


```scala
// deduplicate using guid column with watermark based on eventTime column
streamingDf
 .withWatermark("eventTime", "10 hours") 
 .dropDuplicatesWithinWatermark("guid")

// Without watermark using guid column
streamingDf
 .dropDuplicates("guid")

// With watermark using guid and eventTime columns
streamingDf
 .withWatermark("eventTime", "10 seconds") 
 .dropDuplicates("guid", "eventTime")
``` 

> Structured Streaming individually tracks the maximum event time seen in each input stream,
>   calculates watermarks based on the corresponding delay;
>  while the global watermark will safely move at the pace of the slowest stream 
>  and the query output will be delayed accordingly.