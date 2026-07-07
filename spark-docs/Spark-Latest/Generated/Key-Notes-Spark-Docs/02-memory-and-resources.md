# 02 — Memory Model & Resource Sizing

> **The Spark documentation has its own hardware-provisioning page.** This file uses *only* that page plus `tuning.html` and `configuration.html`. No Cloudera, no Databricks, no vendor blog.

## Unified memory model (Spark 1.6+)

![Memory model](./02-memory-model.svg)

### The two categories of executor memory

From **tuning.html** ("Memory Management Overview"):

> "Memory usage in Spark largely falls under one of two categories: execution and storage. Execution memory refers to that used for computation in shuffles, joins, sorts and aggregations, while storage memory refers to that used for caching and propagating internal data across the cluster. In Spark, execution and storage share a unified region (M). When no execution memory is used, storage can acquire all the available memory and vice versa. Execution may evict storage if necessary, but only until total storage memory usage falls under a certain threshold (R). In other words, R describes a subregion within M where cached blocks are never evicted. Storage may not evict execution due to complexities in implementation."

> "This design ensures several desirable properties. First, applications that do not use caching can use the entire space for execution, obviating unnecessary disk spills. Second, applications that do use caching can reserve a minimum storage space (R) where their data blocks are immune to being evicted. Lastly, this approach provides reasonable out-of-the-box performance for a variety of workloads without requiring user expertise of how memory is divided internally."

### The two knobs (and don't touch them)

From **tuning.html**:

> "Although there are two relevant configurations, the typical user should not need to adjust them as the default values are applicable to most workloads:
> - `spark.memory.fraction` expresses the size of M as a fraction of the (JVM heap space - 300MiB) (default 0.6). The rest of the space (40%) is reserved for user data structures, internal metadata in Spark, and safeguarding against OOM errors in the case of sparse and unusually large records.
> - `spark.memory.storageFraction` expresses the size of R as a fraction of M (default 0.5). R is the storage space within M where cached blocks immune to being evicted by execution."

> "The value of `spark.memory.fraction` should be set in order to fit this amount of heap space comfortably within the JVM's old or 'tenured' generation. See the discussion of advanced GC tuning below for details."

### Inside the heap — formula

Reconstructed verbatim from `tuning.html` above:

```
JVM Heap                       =  spark.executor.memory
  Reserved system memory       =  300 MiB (constant; cited in spark.memory.fraction definition)
  User Memory                  ≈ (Heap − 300 MiB) × (1 − spark.memory.fraction)   // default 40%
  Spark Memory (M)             =  (Heap − 300 MiB) × spark.memory.fraction        // default 60%
    Storage Memory (R, immune) =  M × spark.memory.storageFraction                // default 50% of M
    Execution Memory           =  M − R   (but execution may evict storage above R)
```

### Off-heap overhead (outside the heap)

From **configuration.html** ("Application Properties"):

> `spark.executor.memoryOverhead` default: `executorMemory * spark.executor.memoryOverheadFactor, with minimum of spark.executor.minMemoryOverhead`. "Amount of additional memory to be allocated per executor process, in MiB unless otherwise specified. This is memory that accounts for things like VM overheads, interned strings, other native overheads, etc. This tends to grow with the executor size (typically 6-10%). This option is currently supported on YARN and Kubernetes."

> "*Note:* Additional memory includes PySpark executor memory (when `spark.executor.pyspark.memory` is not configured) and memory used by other non-executor processes running in the same container. **The maximum memory size of container to running executor is determined by the sum of `spark.executor.memoryOverhead`, `spark.executor.memory`, `spark.memory.offHeap.size` and `spark.executor.pyspark.memory`.**"

> `spark.executor.memoryOverheadFactor` default: **0.10**. (since 3.3) "Fraction of executor memory to be allocated as additional non-heap memory per executor process. This is memory that accounts for things like VM overheads, interned strings, other native overheads, etc. This tends to grow with the container size. This value defaults to 0.10 except for Kubernetes non-JVM jobs, which defaults to 0.40. This is done as non-JVM tasks need more non-JVM heap space and such tasks commonly fail with 'Memory Overhead Exceeded' errors."

> `spark.executor.minMemoryOverhead` default: **384m**. (since 4.0)

### Off-heap memory (Tungsten)

From **configuration.html** ("Memory Management"):

> `spark.memory.offHeap.enabled` default: **false**. "If true, Spark will attempt to use off-heap memory for certain operations. If off-heap memory use is enabled, then `spark.memory.offHeap.size` must be positive."

> `spark.memory.offHeap.size` default: **0**. "The absolute amount of memory which can be used for off-heap allocation, in bytes unless otherwise specified. This setting has no impact on heap memory usage, so if your executors' total memory consumption must fit within some hard limit then be sure to shrink your JVM heap size accordingly."

## How Spark itself recommends sizing hardware

This is the official **hardware-provisioning.html** page, quoted verbatim.

### Storage systems

> "Because most Spark jobs will likely have to read input data from an external storage system (e.g. the Hadoop File System, or HBase), it is important to place it **as close to this system as possible**. We recommend the following:
> - If at all possible, run Spark on the same nodes as HDFS. The simplest way is to set up a Spark standalone mode cluster on the same nodes, and configure Spark and Hadoop's memory and CPU usage to avoid interference…
> - If this is not possible, run Spark on different nodes in the same local-area network as HDFS.
> - For low-latency data stores like HBase, it may be preferable to run computing jobs on different nodes than the storage system to avoid interference."

### Local disks

> "While Spark can perform a lot of its computation in memory, it still uses local disks to store data that doesn't fit in RAM, as well as to preserve intermediate output between stages. We recommend having **4-8 disks** per node, configured *without* RAID (just as separate mount points). In Linux, mount the disks with the `noatime` option to reduce unnecessary writes. In Spark, configure the `spark.local.dir` variable to be a comma-separated list of the local disks. If you are running HDFS, it's fine to use the same disks as HDFS."

### Memory

> "In general, Spark can run well with anywhere from **8 GiB to hundreds of gigabytes** of memory per machine. In all cases, we recommend allocating only at most 75% of the memory for Spark; leave the rest for the operating system and buffer cache."

> "How much memory you will need will depend on your application. To determine how much your application uses for a certain dataset size, load part of your dataset in a Spark RDD and use the Storage tab of Spark's monitoring UI (`http://<driver-node>:4040`) to see its size in memory. Note that memory usage is greatly affected by storage level and serialization format – see the tuning guide for tips on how to reduce it."

> "Finally, note that the Java VM does not always behave well with more than **200 GiB** of RAM. If you purchase machines with more RAM than this, you can launch multiple executors in a single node. In Spark's standalone mode, a worker is responsible for launching multiple executors according to its available memory and cores, and each executor will be launched in a separate Java VM."

### Network

> "In our experience, when the data is in memory, a lot of Spark applications are network-bound. Using a **10 Gigabit** or higher network is the best way to make these applications faster. This is especially true for 'distributed reduce' applications such as group-bys, reduce-bys, and SQL joins. In any given application, you can see how much data Spark shuffles across the network from the application's monitoring UI (`http://<driver-node>:4040`)."

### CPU cores

> "Spark scales well to tens of CPU cores per machine because it performs minimal sharing between threads. You should likely provision at least **8-16 cores** per machine. Depending on the CPU cost of your workload, you may also need more: once data is in memory, most applications are either CPU- or network-bound."

<div style="background-color: #E3F2FD; border-left: 6px solid #1E88E5; padding: 15px; margin: 10px 0; border-radius: 4px; color: #0D47A1;">
  <strong style="color: #1565C0;">ℹ️ NOTE — what Spark does NOT prescribe</strong><br>
  Spark 4.1.1 documentation does <b>not</b> say "use exactly 5 cores per executor" or "cap heap at 64 GB per executor" — those are popular community recommendations, not statements in the official docs. The official guidance is the four bullets above (4-8 disks, 8 GiB to hundreds of GiB, allocate 75%, 8-16 cores per machine, 200 GiB JVM caution, 10 Gigabit network).
</div>

## Partition sizing — what's in the docs

From **sql-performance-tuning.html** ("Tuning Partitions"):

| Property | Default | Verbatim meaning |
| --- | --- | --- |
| `spark.sql.files.maxPartitionBytes` | `134217728 (128 MB)` | "The maximum number of bytes to pack into a single partition when reading files. This configuration is effective only when using file-based sources such as Parquet, JSON and ORC." (since 2.0) |
| `spark.sql.files.openCostInBytes` | `4194304 (4 MB)` | "The estimated cost to open a file, measured by the number of bytes that could be scanned in the same time. This is used when putting multiple files into a partition. It is better to over-estimate, then the partitions with small files will be faster than partitions with bigger files (which is scheduled first)." (since 2.0) |
| `spark.sql.files.minPartitionNum` | Default Parallelism | "The suggested (not guaranteed) minimum number of split file partitions. If not set, the default value is `spark.sql.leafNodeDefaultParallelism`." (since 3.1) |
| `spark.sql.files.maxPartitionNum` | None | "The suggested (not guaranteed) maximum number of split file partitions. If it is set, Spark will rescale each partition to make the number of partitions is close to this value if the initial number of partitions exceeds this value." (since 3.5) |
| `spark.sql.shuffle.partitions` | `200` | "Configures the number of partitions to use when shuffling data for joins or aggregations." (since 1.1) |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | `64 MB` | "The advisory size in bytes of the shuffle partition during adaptive optimization (when `spark.sql.adaptive.enabled` is true). It takes effect when Spark coalesces small shuffle partitions or splits skewed shuffle partition." (since 3.0) |

## Garbage collection

From **tuning.html** ("Garbage Collection Tuning"):

> "JVM garbage collection can be a problem when you have large 'churn' in terms of the RDDs stored by your program. (It is usually not a problem in programs that just read an RDD once and then run many operations on it.) When Java needs to evict old objects to make room for new ones, it will need to trace through all your Java objects and find the unused ones. The main point to remember here is that *the cost of garbage collection is proportional to the number of Java objects*, so using data structures with fewer objects (e.g. an array of Ints instead of a LinkedList) greatly lowers this cost. An even better method is to persist objects in serialized form, as described above: now there will be only *one* object (a byte array) per RDD partition. Before trying other techniques, the first thing to try if GC is a problem is to use serialized caching."

### Measuring GC

> "The first step in GC tuning is to collect statistics on how frequently garbage collection occurs and the amount of time spent GC. This can be done by adding `-verbose:gc -XX:+PrintGCDetails -XX:+PrintGCTimeStamps` to the Java options. Next time your Spark job is run, you will see messages printed in the worker's logs each time a garbage collection occurs."

### G1 + JDK 17 are the new defaults

> "Since 4.0.0, Spark uses JDK 17 by default, which also makes the G1GC garbage collector the default. Note that with large executor heap sizes, it may be important to increase the G1 region size with `-XX:G1HeapRegionSize`."

### Eden sizing rule from the docs

> "If there are too many minor collections but not many major GCs, allocating more memory for Eden would help. You can set the size of the Eden to be an over-estimate of how much memory each task will need. If the size of Eden is determined to be E, then you can set the size of the Young generation using the option `-Xmn=4/3*E`. (The scaling up by 4/3 is to account for space used by survivor regions as well.)"

> "In the GC stats that are printed, if the OldGen is close to being full, reduce the amount of memory used for caching by lowering `spark.memory.fraction`; it is better to cache fewer objects than to slow down task execution. Alternatively, consider decreasing the size of the Young generation. This means lowering `-Xmn` if you've set it as above. If not, try changing the value of the JVM's NewRatio parameter. Many JVMs default this to 2, meaning that the Old generation occupies 2/3 of the heap. It should be large enough such that this fraction exceeds `spark.memory.fraction`."

### A worked example from the docs

> "As an example, if your task is reading data from HDFS, the amount of memory used by the task can be estimated using the size of the data block read from HDFS. Note that the size of a decompressed block is often 2 or 3 times the size of the block. So if we wish to have 3 or 4 tasks' worth of working space, and the HDFS block size is 128 MiB, we can estimate the size of Eden to be `4*3*128MiB`."

## Driver-side limits

From **configuration.html**:

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.driver.memory` | `1g` | "Amount of memory to use for the driver process…" |
| `spark.driver.maxResultSize` | `1g` | "Limit of total size of serialized results of all partitions for each Spark action (e.g. collect). Should be at least 1M, or 0 for unlimited. Jobs will be aborted if the total size is above this limit. Having a high limit may cause out-of-memory errors in driver." |
| `spark.broadcast.blockSize` | `4m` | "Size of each piece of a block for TorrentBroadcastFactory, in KiB unless otherwise specified. Too large a value decreases parallelism during broadcast (makes it slower); however, if it is too small, BlockManager might take a performance hit." |

## References

All from `https://spark.apache.org/docs/latest/`:

- `tuning.html` — Memory Management Overview, GC Tuning, Eden sizing example
- `hardware-provisioning.html` — 4-8 disks, 8 GiB-to-hundreds-of-GiB, 75% rule, 200 GiB JVM caution, 10 Gigabit network, 8-16 cores per machine
- `configuration.html` — every default and "Since Version" cited
- `sql-performance-tuning.html` — file-source partition sizing defaults
