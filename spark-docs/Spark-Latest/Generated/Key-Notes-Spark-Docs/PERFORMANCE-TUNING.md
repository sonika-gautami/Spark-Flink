# Spark 4.1.1 — Performance & Tuning Reference

A single-source-only extract. Every line below is taken verbatim from one of the **five pages** listed below. Nothing else. No inference, no merging with other Spark docs, no third-party material.

## Sources (exactly these five — no others used)

| Tag | URL |
| --- | --- |
| `s4_hardware-provisioning` | https://spark.apache.org/docs/latest/hardware-provisioning.html |
| `s4_tuning` | https://spark.apache.org/docs/latest/tuning.html |
| `s4_sql-performance-tuning` | https://spark.apache.org/docs/latest/sql-performance-tuning.html |
| `s4_streaming-perf-tips` | https://spark.apache.org/docs/latest/streaming/performance-tips.html |
| `s4_streaming-additional` | https://spark.apache.org/docs/latest/streaming/additional-information.html |

All five pages are stamped "Spark 4.1.1 Documentation" in their page title.

<div style="background-color: #E3F2FD; border-left: 6px solid #1E88E5; padding: 15px; margin: 10px 0; border-radius: 4px; color: #0D47A1;">
  <strong style="color: #1565C0;">ℹ️ NOTE — convention</strong><br>
  Every quoted block ends with its source tag. If a fact is not quoted from one of the five sources, it is not in this document. The two streaming pages are short; everything material from them is reproduced below.
</div>

---

# Part 1 — Hardware Provisioning  (source: `s4_hardware-provisioning`)

## 1.1 The opening framing

> "A common question received by Spark developers is how to configure hardware for it. While the right hardware will depend on the situation, we make the following recommendations." — `s4_hardware-provisioning`

## 1.2 Storage Systems

> "Because most Spark jobs will likely have to read input data from an external storage system (e.g. the Hadoop File System, or HBase), it is important to place it **as close to this system as possible**. We recommend the following:" — `s4_hardware-provisioning`

> "If at all possible, run Spark on the same nodes as HDFS. The simplest way is to set up a Spark standalone mode cluster on the same nodes, and configure Spark and Hadoop's memory and CPU usage to avoid interference (for Hadoop, the relevant options are `mapred.child.java.opts` for the per-task memory and `mapreduce.tasktracker.map.tasks.maximum` and `mapreduce.tasktracker.reduce.tasks.maximum` for number of tasks). Alternatively, you can run Hadoop and Spark on a common cluster manager like Hadoop YARN." — `s4_hardware-provisioning`

> "If this is not possible, run Spark on different nodes in the same local-area network as HDFS." — `s4_hardware-provisioning`

> "For low-latency data stores like HBase, it may be preferable to run computing jobs on different nodes than the storage system to avoid interference." — `s4_hardware-provisioning`

## 1.3 Local Disks

> "While Spark can perform a lot of its computation in memory, it still uses local disks to store data that doesn't fit in RAM, as well as to preserve intermediate output between stages. We recommend having **4-8 disks** per node, configured *without* RAID (just as separate mount points). In Linux, mount the disks with the `noatime` option to reduce unnecessary writes. In Spark, configure the `spark.local.dir` variable to be a comma-separated list of the local disks. If you are running HDFS, it's fine to use the same disks as HDFS." — `s4_hardware-provisioning`

## 1.4 Memory

> "In general, Spark can run well with anywhere from **8 GiB to hundreds of gigabytes** of memory per machine. In all cases, we recommend allocating only at most 75% of the memory for Spark; leave the rest for the operating system and buffer cache." — `s4_hardware-provisioning`

> "How much memory you will need will depend on your application. To determine how much your application uses for a certain dataset size, load part of your dataset in a Spark RDD and use the Storage tab of Spark's monitoring UI (`http://<driver-node>:4040`) to see its size in memory. Note that memory usage is greatly affected by storage level and serialization format – see the tuning guide for tips on how to reduce it." — `s4_hardware-provisioning`

> "Finally, note that the Java VM does not always behave well with more than 200 GiB of RAM. If you purchase machines with more RAM than this, you can launch multiple executors in a single node. In Spark's standalone mode, a worker is responsible for launching multiple executors according to its available memory and cores, and each executor will be launched in a separate Java VM." — `s4_hardware-provisioning`

## 1.5 Network

> "In our experience, when the data is in memory, a lot of Spark applications are network-bound. Using a **10 Gigabit** or higher network is the best way to make these applications faster. This is especially true for 'distributed reduce' applications such as group-bys, reduce-bys, and SQL joins. In any given application, you can see how much data Spark shuffles across the network from the application's monitoring UI (`http://<driver-node>:4040`)." — `s4_hardware-provisioning`

## 1.6 CPU Cores

> "Spark scales well to tens of CPU cores per machine because it performs minimal sharing between threads. You should likely provision at least **8-16 cores** per machine. Depending on the CPU cost of your workload, you may also need more: once data is in memory, most applications are either CPU- or network-bound." — `s4_hardware-provisioning`

---

# Part 2 — Tuning Spark (source: `s4_tuning`)

## 2.1 Opening framing

> "Because of the in-memory nature of most Spark computations, Spark programs can be bottlenecked by any resource in the cluster: CPU, network bandwidth, or memory. Most often, if the data fits in memory, the bottleneck is network bandwidth, but sometimes, you also need to do some tuning, such as storing RDDs in serialized form, to decrease memory usage." — `s4_tuning`

> "This guide will cover two main topics: data serialization, which is crucial for good network performance and can also reduce memory use, and memory tuning. We also sketch several smaller topics." — `s4_tuning`

## 2.2 Data Serialization

> "Serialization plays an important role in the performance of any distributed application. Formats that are slow to serialize objects into, or consume a large number of bytes, will greatly slow down the computation. **Often, this will be the first thing you should tune to optimize a Spark application.** Spark aims to strike a balance between convenience (allowing you to work with any Java type in your operations) and performance. It provides two serialization libraries:" — `s4_tuning`

> "**Java serialization**: By default, Spark serializes objects using Java's `ObjectOutputStream` framework, and can work with any class you create that implements `java.io.Serializable`. You can also control the performance of your serialization more closely by extending `java.io.Externalizable`. Java serialization is flexible but often quite slow, and leads to large serialized formats for many classes." — `s4_tuning`

> "**Kryo serialization**: Spark can also use the Kryo library (version 4) to serialize objects more quickly. Kryo is significantly faster and more compact than Java serialization (often as much as 10x), but does not support all `Serializable` types and requires you to *register* the classes you'll use in the program in advance for best performance." — `s4_tuning`

> "You can switch to using Kryo by initializing your job with a SparkConf and calling `conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")`. This setting configures the serializer used for not only shuffling data between worker nodes but also when serializing RDDs to disk. The only reason Kryo is not the default is because of the custom registration requirement, but we recommend trying it in any network-intensive application. Since Spark 2.0.0, we internally use Kryo serializer when shuffling RDDs with simple types, arrays of simple types, or string type." — `s4_tuning`

> "Spark automatically includes Kryo serializers for the many commonly-used core Scala classes covered in the AllScalaRegistrar from the Twitter chill library." — `s4_tuning`

> "To register your own custom classes with Kryo, use the `registerKryoClasses` method." — `s4_tuning`

Verbatim code block from `s4_tuning`:

```scala
val conf = new SparkConf().setMaster(...).setAppName(...)
conf.registerKryoClasses(Array(classOf[MyClass1], classOf[MyClass2]))
val sc = new SparkContext(conf)
```

> "If your objects are large, you may also need to increase the `spark.kryoserializer.buffer` config. This value needs to be large enough to hold the *largest* object you will serialize." — `s4_tuning`

> "Finally, if you don't register your custom classes, Kryo will still work, but it will have to store the full class name with each object, which is wasteful." — `s4_tuning`

## 2.3 Memory Tuning — Java object overhead

> "There are three considerations in tuning memory usage: the *amount* of memory used by your objects (you may want your entire dataset to fit in memory), the *cost* of accessing those objects, and the overhead of *garbage collection* (if you have high turnover in terms of objects)." — `s4_tuning`

> "By default, Java objects are fast to access, but can easily consume a factor of 2-5x more space than the 'raw' data inside their fields. This is due to several reasons:" — `s4_tuning`

> "Each distinct Java object has an 'object header', which is about 16 bytes and contains information such as a pointer to its class. For an object with very little data in it (say one `Int` field), this can be bigger than the data." — `s4_tuning`

> "Java `String`s have about 40 bytes of overhead over the raw string data (since they store it in an array of `Char`s and keep extra data such as the length), and store each character as *two* bytes due to `String`'s internal usage of UTF-16 encoding. Thus a 10-character string can easily consume 60 bytes." — `s4_tuning`

> "Common collection classes, such as `HashMap` and `LinkedList`, use linked data structures, where there is a 'wrapper' object for each entry (e.g. `Map.Entry`). This object not only has a header, but also pointers (typically 8 bytes each) to the next object in the list." — `s4_tuning`

> "Collections of primitive types often store them as 'boxed' objects such as `java.lang.Integer`." — `s4_tuning`

## 2.4 Memory Management Overview

> "Memory usage in Spark largely falls under one of two categories: execution and storage. Execution memory refers to that used for computation in shuffles, joins, sorts and aggregations, while storage memory refers to that used for caching and propagating internal data across the cluster. In Spark, execution and storage share a unified region (M). When no execution memory is used, storage can acquire all the available memory and vice versa. Execution may evict storage if necessary, but only until total storage memory usage falls under a certain threshold (R). In other words, `R` describes a subregion within `M` where cached blocks are never evicted. Storage may not evict execution due to complexities in implementation." — `s4_tuning`

> "This design ensures several desirable properties. First, applications that do not use caching can use the entire space for execution, obviating unnecessary disk spills. Second, applications that do use caching can reserve a minimum storage space (R) where their data blocks are immune to being evicted. Lastly, this approach provides reasonable out-of-the-box performance for a variety of workloads without requiring user expertise of how memory is divided internally." — `s4_tuning`

> "Although there are two relevant configurations, the typical user should not need to adjust them as the default values are applicable to most workloads:" — `s4_tuning`

> "`spark.memory.fraction` expresses the size of `M` as a fraction of the (JVM heap space - 300MiB) (default 0.6). The rest of the space (40%) is reserved for user data structures, internal metadata in Spark, and safeguarding against OOM errors in the case of sparse and unusually large records." — `s4_tuning`

> "`spark.memory.storageFraction` expresses the size of `R` as a fraction of `M` (default 0.5). `R` is the storage space within `M` where cached blocks immune to being evicted by execution." — `s4_tuning`

> "The value of `spark.memory.fraction` should be set in order to fit this amount of heap space comfortably within the JVM's old or 'tenured' generation. See the discussion of advanced GC tuning below for details." — `s4_tuning`

## 2.5 Determining Memory Consumption

> "The best way to size the amount of memory consumption a dataset will require is to create an RDD, put it into cache, and look at the 'Storage' page in the web UI. The page will tell you how much memory the RDD is occupying." — `s4_tuning`

> "To estimate the memory consumption of a particular object, use `SizeEstimator`'s `estimate` method. This is useful for experimenting with different data layouts to trim memory usage, as well as determining the amount of space a broadcast variable will occupy on each executor heap." — `s4_tuning`

## 2.6 Tuning Data Structures

> "The first way to reduce memory consumption is to avoid the Java features that add overhead, such as pointer-based data structures and wrapper objects. There are several ways to do this:" — `s4_tuning`

> "1. Design your data structures to prefer arrays of objects, and primitive types, instead of the standard Java or Scala collection classes (e.g. `HashMap`). The fastutil library provides convenient collection classes for primitive types that are compatible with the Java standard library." — `s4_tuning`

> "2. Avoid nested structures with a lot of small objects and pointers when possible." — `s4_tuning`

> "3. Consider using numeric IDs or enumeration objects instead of strings for keys." — `s4_tuning`

> "4. If you have less than 32 GiB of RAM, set the JVM flag `-XX:+UseCompressedOops` to make pointers be four bytes instead of eight. You can add these options in `spark-env.sh`." — `s4_tuning`

## 2.7 Serialized RDD Storage

> "When your objects are still too large to efficiently store despite this tuning, a much simpler way to reduce memory usage is to store them in *serialized* form, using the serialized StorageLevels in the RDD persistence API, such as `MEMORY_ONLY_SER`. Spark will then store each RDD partition as one large byte array. The only downside of storing data in serialized form is slower access times, due to having to deserialize each object on the fly. We highly recommend using Kryo if you want to cache data in serialized form, as it leads to much smaller sizes than Java serialization (and certainly than raw Java objects)." — `s4_tuning`

## 2.8 Garbage Collection Tuning

> "JVM garbage collection can be a problem when you have large 'churn' in terms of the RDDs stored by your program. (It is usually not a problem in programs that just read an RDD once and then run many operations on it.) When Java needs to evict old objects to make room for new ones, it will need to trace through all your Java objects and find the unused ones. **The main point to remember here is that *the cost of garbage collection is proportional to the number of Java objects*, so using data structures with fewer objects (e.g. an array of `Int`s instead of a `LinkedList`) greatly lowers this cost.** An even better method is to persist objects in serialized form, as described above: now there will be only *one* object (a byte array) per RDD partition. **Before trying other techniques, the first thing to try if GC is a problem is to use serialized caching.**" — `s4_tuning`

> "GC can also be a problem due to interference between your tasks' working memory (the amount of space needed to run the task) and the RDDs cached on your nodes. We will discuss how to control the space allocated to the RDD cache to mitigate this." — `s4_tuning`

### 2.8.1 Measuring the Impact of GC

> "The first step in GC tuning is to collect statistics on how frequently garbage collection occurs and the amount of time spent GC. This can be done by adding `-verbose:gc -XX:+PrintGCDetails -XX:+PrintGCTimeStamps` to the Java options. (See the configuration guide for info on passing Java options to Spark jobs.) Next time your Spark job is run, you will see messages printed in the worker's logs each time a garbage collection occurs. Note these logs will be on your cluster's worker nodes (in the `stdout` files in their work directories), *not* on your driver program." — `s4_tuning`

### 2.8.2 Advanced GC Tuning

> "To further tune garbage collection, we first need to understand some basic information about memory management in the JVM:" — `s4_tuning`

> "Java Heap space is divided into two regions Young and Old. The Young generation is meant to hold short-lived objects while the Old generation is intended for objects with longer lifetimes." — `s4_tuning`

> "The Young generation is further divided into three regions [Eden, Survivor1, Survivor2]." — `s4_tuning`

> "A simplified description of the garbage collection procedure: When Eden is full, a minor GC is run on Eden and objects that are alive from Eden and Survivor1 are copied to Survivor2. The Survivor regions are swapped. If an object is old enough or Survivor2 is full, it is moved to Old. Finally, when Old is close to full, a full GC is invoked." — `s4_tuning`

> "The goal of GC tuning in Spark is to ensure that only long-lived RDDs are stored in the Old generation and that the Young generation is sufficiently sized to store short-lived objects. This will help avoid full GCs to collect temporary objects created during task execution. Some steps which may be useful are:" — `s4_tuning`

> "Check if there are too many garbage collections by collecting GC stats. If a full GC is invoked multiple times before a task completes, it means that there isn't enough memory available for executing tasks." — `s4_tuning`

> "If there are too many minor collections but not many major GCs, allocating more memory for Eden would help. You can set the size of the Eden to be an over-estimate of how much memory each task will need. If the size of Eden is determined to be `E`, then you can set the size of the Young generation using the option `-Xmn=4/3*E`. (The scaling up by 4/3 is to account for space used by survivor regions as well.)" — `s4_tuning`

> "In the GC stats that are printed, if the OldGen is close to being full, reduce the amount of memory used for caching by lowering `spark.memory.fraction`; it is better to cache fewer objects than to slow down task execution. Alternatively, consider decreasing the size of the Young generation. This means lowering `-Xmn` if you've set it as above. If not, try changing the value of the JVM's `NewRatio` parameter. Many JVMs default this to 2, meaning that the Old generation occupies 2/3 of the heap. It should be large enough such that this fraction exceeds `spark.memory.fraction`." — `s4_tuning`

> "Since 4.0.0, Spark uses JDK 17 by default, which also makes the G1GC garbage collector the default. Note that with large executor heap sizes, it may be important to increase the G1 region size with `-XX:G1HeapRegionSize`." — `s4_tuning`

> "As an example, if your task is reading data from HDFS, the amount of memory used by the task can be estimated using the size of the data block read from HDFS. Note that the size of a decompressed block is often 2 or 3 times the size of the block. So if we wish to have 3 or 4 tasks' worth of working space, and the HDFS block size is 128 MiB, we can estimate the size of Eden to be `4*3*128MiB`." — `s4_tuning`

> "Monitor how the frequency and time taken by garbage collection changes with the new settings." — `s4_tuning`

> "Our experience suggests that the effect of GC tuning depends on your application and the amount of memory available. There are many more tuning options described online, but at a high level, managing how frequently full GC takes place can help in reducing the overhead." — `s4_tuning`

> "GC tuning flags for executors can be specified by setting `spark.executor.defaultJavaOptions` or `spark.executor.extraJavaOptions` in a job's configuration." — `s4_tuning`

## 2.9 Level of Parallelism

> "Clusters will not be fully utilized unless you set the level of parallelism for each operation high enough. Spark automatically sets the number of 'map' tasks to run on each file according to its size (though you can control it through optional parameters to `SparkContext.textFile`, etc), and for distributed 'reduce' operations, such as `groupByKey` and `reduceByKey`, it uses the largest parent RDD's number of partitions. You can pass the level of parallelism as a second argument (see the `spark.PairRDDFunctions` documentation), or set the config property `spark.default.parallelism` to change the default. **In general, we recommend 2-3 tasks per CPU core in your cluster.**" — `s4_tuning`

## 2.10 Parallel Listing on Input Paths

> "Sometimes you may also need to increase directory listing parallelism when job input has large number of directories, otherwise the process could take a very long time, especially when against object store like S3. If your job works on RDD with Hadoop input formats (e.g., via `SparkContext.sequenceFile`), the parallelism is controlled via `spark.hadoop.mapreduce.input.fileinputformat.list-status.num-threads` (currently default is 1)." — `s4_tuning`

> "For Spark SQL with file-based data sources, you can tune `spark.sql.sources.parallelPartitionDiscovery.threshold` and `spark.sql.sources.parallelPartitionDiscovery.parallelism` to improve listing parallelism. Please refer to Spark SQL performance tuning guide for more details." — `s4_tuning`

## 2.11 Memory Usage of Reduce Tasks

> "Sometimes, you will get an OutOfMemoryError not because your RDDs don't fit in memory, but because the working set of one of your tasks, such as one of the reduce tasks in `groupByKey`, was too large. Spark's shuffle operations (`sortByKey`, `groupByKey`, `reduceByKey`, `join`, etc) build a hash table within each task to perform the grouping, which can often be large. **The simplest fix here is to *increase the level of parallelism*, so that each task's input set is smaller. Spark can efficiently support tasks as short as 200 ms, because it reuses one executor JVM across many tasks and it has a low task launching cost, so you can safely increase the level of parallelism to more than the number of cores in your clusters.**" — `s4_tuning`

## 2.12 Broadcasting Large Variables

> "Using the broadcast functionality available in `SparkContext` can greatly reduce the size of each serialized task, and the cost of launching a job over a cluster. If your tasks use any large object from the driver program inside of them (e.g. a static lookup table), consider turning it into a broadcast variable. Spark prints the serialized size of each task on the master, so you can look at that to decide whether your tasks are too large; **in general, tasks larger than about 20 KiB are probably worth optimizing.**" — `s4_tuning`

## 2.13 Data Locality

> "Data locality can have a major impact on the performance of Spark jobs. If data and the code that operates on it are together, then computation tends to be fast. But if code and data are separated, one must move to the other. Typically, it is faster to ship serialized code from place to place than a chunk of data because code size is much smaller than data. Spark builds its scheduling around this general principle of data locality." — `s4_tuning`

> "Data locality is how close data is to the code processing it. There are several levels of locality based on the data's current location. In order from closest to farthest:" — `s4_tuning`

> "`PROCESS_LOCAL` data is in the same JVM as the running code. This is the best locality possible." — `s4_tuning`

> "`NODE_LOCAL` data is on the same node. Examples might be in HDFS on the same node, or in another executor on the same node. This is a little slower than `PROCESS_LOCAL` because the data has to travel between processes." — `s4_tuning`

> "`NO_PREF` data is accessed equally quickly from anywhere and has no locality preference." — `s4_tuning`

> "`RACK_LOCAL` data is on the same rack of servers. Data is on a different server on the same rack so needs to be sent over the network, typically through a single switch." — `s4_tuning`

> "`ANY` data is elsewhere on the network and not in the same rack." — `s4_tuning`

> "Spark prefers to schedule all tasks at the best locality level, but this is not always possible. In situations where there is no unprocessed data on any idle executor, Spark switches to lower locality levels. There are two options: a) wait until a busy CPU frees up to start a task on data on the same server, or b) immediately start a new task in a farther away place that requires moving data there." — `s4_tuning`

> "What Spark typically does is wait a bit in the hopes that a busy CPU frees up. Once that timeout expires, it starts moving the data from far away to the free CPU. The wait timeout for fallback between each level can be configured individually or all together in one parameter; see the `spark.locality` parameters on the configuration page for details. You should increase these settings if your tasks are long and see poor locality, but the default usually works well." — `s4_tuning`

## 2.14 Summary

> "This has been a short guide to point out the main concerns you should know about when tuning a Spark application – most importantly, data serialization and memory tuning. For most programs, switching to Kryo serialization and persisting data in serialized form will solve most common performance issues." — `s4_tuning`

---

# Part 3 — SQL Performance Tuning  (source: `s4_sql-performance-tuning`)

## 3.1 Opening framing

> "Spark offers many techniques for tuning the performance of DataFrame or SQL workloads. Those techniques, broadly speaking, include caching data, altering how datasets are partitioned, selecting the optimal join strategy, and providing the optimizer with additional information it can use to build more efficient execution plans." — `s4_sql-performance-tuning`

## 3.2 Caching Data

> "Spark SQL can cache tables using an in-memory columnar format by calling `spark.catalog.cacheTable("tableName")` or `dataFrame.cache()`. Then Spark SQL will scan only required columns and will automatically tune compression to minimize memory usage and GC pressure. You can call `spark.catalog.uncacheTable("tableName")` or `dataFrame.unpersist()` to remove the table from memory." — `s4_sql-performance-tuning`

> "Configuration of in-memory caching can be done via `spark.conf.set` or by running `SET key=value` commands using SQL." — `s4_sql-performance-tuning`

Verbatim table from `s4_sql-performance-tuning`:

| Property Name | Default | Meaning | Since Version |
| --- | --- | --- | --- |
| `spark.sql.inMemoryColumnarStorage.compressed` | true | When set to true, Spark SQL will automatically select a compression codec for each column based on statistics of the data. | 1.0.1 |
| `spark.sql.inMemoryColumnarStorage.batchSize` | 10000 | Controls the size of batches for columnar caching. Larger batch sizes can improve memory utilization and compression, but risk OOMs when caching data. | 1.1.1 |

## 3.3 Tuning Partitions

Verbatim table from `s4_sql-performance-tuning`:

| Property Name | Default | Meaning | Since Version |
| --- | --- | --- | --- |
| `spark.sql.files.maxPartitionBytes` | 134217728 (128 MB) | The maximum number of bytes to pack into a single partition when reading files. This configuration is effective only when using file-based sources such as Parquet, JSON and ORC. | 2.0.0 |
| `spark.sql.files.openCostInBytes` | 4194304 (4 MB) | The estimated cost to open a file, measured by the number of bytes that could be scanned in the same time. This is used when putting multiple files into a partition. It is better to over-estimate, then the partitions with small files will be faster than partitions with bigger files (which is scheduled first). This configuration is effective only when using file-based sources such as Parquet, JSON and ORC. | 2.0.0 |
| `spark.sql.files.minPartitionNum` | Default Parallelism | The suggested (not guaranteed) minimum number of split file partitions. If not set, the default value is `spark.sql.leafNodeDefaultParallelism`. This configuration is effective only when using file-based sources such as Parquet, JSON and ORC. | 3.1.0 |
| `spark.sql.files.maxPartitionNum` | None | The suggested (not guaranteed) maximum number of split file partitions. If it is set, Spark will rescale each partition to make the number of partitions is close to this value if the initial number of partitions exceeds this value. This configuration is effective only when using file-based sources such as Parquet, JSON and ORC. | 3.5.0 |
| `spark.sql.shuffle.partitions` | 200 | Configures the number of partitions to use when shuffling data for joins or aggregations. | 1.1.0 |
| `spark.sql.sources.parallelPartitionDiscovery.threshold` | 32 | Configures the threshold to enable parallel listing for job input paths. If the number of input paths is larger than this threshold, Spark will list the files by using Spark distributed job. Otherwise, it will fallback to sequential listing. This configuration is only effective when using file-based data sources such as Parquet, ORC and JSON. | 1.5.0 |
| `spark.sql.sources.parallelPartitionDiscovery.parallelism` | 10000 | Configures the maximum listing parallelism for job input paths. In case the number of input paths is larger than this value, it will be throttled down to use this value. This configuration is only effective when using file-based data sources such as Parquet, ORC and JSON. | 2.1.1 |

### 3.3.1 Coalesce Hints

> "Coalesce hints allow Spark SQL users to control the number of output files just like `coalesce`, `repartition` and `repartitionByRange` in the Dataset API, they can be used for performance tuning and reducing the number of output files. The 'COALESCE' hint only has a partition number as a parameter. The 'REPARTITION' hint has a partition number, columns, or both/neither of them as parameters. The 'REPARTITION_BY_RANGE' hint must have column names and a partition number is optional. The 'REBALANCE' hint has an initial partition number, columns, or both/neither of them as parameters." — `s4_sql-performance-tuning`

Verbatim code block from `s4_sql-performance-tuning`:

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

## 3.4 Leveraging Statistics

> "Apache Spark's ability to choose the best execution plan among many possible options is determined in part by its estimates of how many rows will be output by every node in the execution plan (read, filter, join, etc.). Those estimates in turn are based on statistics that are made available to Spark in one of several ways:" — `s4_sql-performance-tuning`

> "**Data source**: Statistics that Spark reads directly from the underlying data source, like the counts and min/max values in the metadata of Parquet files. These statistics are maintained by the underlying data source." — `s4_sql-performance-tuning`

> "**Catalog**: Statistics that Spark reads from the catalog, like the Hive Metastore. These statistics are collected or updated whenever you run `ANALYZE TABLE`." — `s4_sql-performance-tuning`

> "**Runtime**: Statistics that Spark computes itself as a query is running. This is part of the adaptive query execution framework." — `s4_sql-performance-tuning`

> "Missing or inaccurate statistics will hinder Spark's ability to select an optimal plan, and may lead to poor query performance. It's helpful then to inspect the statistics available to Spark and the estimates it makes during query planning and execution." — `s4_sql-performance-tuning`

> "**Data object statistics**: You can inspect the statistics on a table or column with `DESCRIBE EXTENDED`." — `s4_sql-performance-tuning`

> "**Query plan estimates**: You can inspect Spark's cost estimates in the optimized query plan via `EXPLAIN COST` or `DataFrame.explain(mode="cost")`." — `s4_sql-performance-tuning`

> "**Runtime statistics**: You can inspect these statistics in the SQL UI under the 'Details' section as a query is running. Look for `Statistics(..., isRuntime=true)` in the plan." — `s4_sql-performance-tuning`

## 3.5 Optimizing the Join Strategy

### 3.5.1 Automatically Broadcasting Joins

Verbatim table from `s4_sql-performance-tuning`:

| Property Name | Default | Meaning | Since Version |
| --- | --- | --- | --- |
| `spark.sql.autoBroadcastJoinThreshold` | 10485760 (10 MB) | Configures the maximum size in bytes for a table that will be broadcast to all worker nodes when performing a join. By setting this value to -1, broadcasting can be disabled. | 1.1.0 |
| `spark.sql.broadcastTimeout` | 300 | Timeout in seconds for the broadcast wait time in broadcast joins | 1.3.0 |

### 3.5.2 Join Strategy Hints

> "The join strategy hints, namely `BROADCAST`, `MERGE`, `SHUFFLE_HASH` and `SHUFFLE_REPLICATE_NL`, instruct Spark to use the hinted strategy on each specified relation when joining them with another relation. For example, when the `BROADCAST` hint is used on table 't1', broadcast join (either broadcast hash join or broadcast nested loop join depending on whether there is any equi-join key) with 't1' as the build side will be prioritized by Spark even if the size of table 't1' suggested by the statistics is above the configuration `spark.sql.autoBroadcastJoinThreshold`." — `s4_sql-performance-tuning`

> "When different join strategy hints are specified on both sides of a join, Spark prioritizes the `BROADCAST` hint over the `MERGE` hint over the `SHUFFLE_HASH` hint over the `SHUFFLE_REPLICATE_NL` hint. When both sides are specified with the `BROADCAST` hint or the `SHUFFLE_HASH` hint, Spark will pick the build side based on the join type and the sizes of the relations." — `s4_sql-performance-tuning`

> "Note that there is no guarantee that Spark will choose the join strategy specified in the hint since a specific strategy may not support all join types." — `s4_sql-performance-tuning`

Verbatim code blocks from `s4_sql-performance-tuning`:

```scala
spark.table("src").join(spark.table("records").hint("broadcast"), "key").show()
```

```java
spark.table("src").join(spark.table("records").hint("broadcast"), "key").show();
```

```r
src <- sql("SELECT * FROM src")
records <- sql("SELECT * FROM records")
head(join(src, hint(records, "broadcast"), src$key == records$key))
```

```sql
-- We accept BROADCAST, BROADCASTJOIN and MAPJOIN for broadcast hint
SELECT /*+ BROADCAST(r) */ * FROM src s JOIN records r ON s.key = r.key
```

## 3.6 Adaptive Query Execution

> "Adaptive Query Execution (AQE) is an optimization technique in Spark SQL that makes use of the runtime statistics to choose the most efficient query execution plan, which is enabled by default since Apache Spark 3.2.0. Spark SQL can turn on and off AQE by `spark.sql.adaptive.enabled` as an umbrella configuration." — `s4_sql-performance-tuning`

Verbatim table from `s4_sql-performance-tuning`:

| Property Name | Default | Meaning | Since Version |
| --- | --- | --- | --- |
| `spark.sql.adaptive.enabled` | true | When true, enable adaptive query execution, which re-optimizes the query plan in the middle of query execution, based on accurate runtime statistics. | 1.6.0 |

### 3.6.1 Coalescing Post Shuffle Partitions

> "This feature coalesces the post shuffle partitions based on the map output statistics when both `spark.sql.adaptive.enabled` and `spark.sql.adaptive.coalescePartitions.enabled` configurations are true. This feature simplifies the tuning of shuffle partition number when running queries. You do not need to set a proper shuffle partition number to fit your dataset. Spark can pick the proper shuffle partition number at runtime once you set a large enough initial number of shuffle partitions via `spark.sql.adaptive.coalescePartitions.initialPartitionNum` configuration." — `s4_sql-performance-tuning`

Verbatim table from `s4_sql-performance-tuning`:

| Property Name | Default | Meaning | Since Version |
| --- | --- | --- | --- |
| `spark.sql.adaptive.coalescePartitions.enabled` | true | When true and `spark.sql.adaptive.enabled` is true, Spark will coalesce contiguous shuffle partitions according to the target size (specified by `spark.sql.adaptive.advisoryPartitionSizeInBytes`), to avoid too many small tasks. | 3.0.0 |
| `spark.sql.adaptive.coalescePartitions.parallelismFirst` | true | When true, Spark ignores the target size specified by `spark.sql.adaptive.advisoryPartitionSizeInBytes` (default 64MB) when coalescing contiguous shuffle partitions, and only respect the minimum partition size specified by `spark.sql.adaptive.coalescePartitions.minPartitionSize` (default 1MB), to maximize the parallelism. This is to avoid performance regressions when enabling adaptive query execution. **It's recommended to set this config to false on a busy cluster to make resource utilization more efficient (not many small tasks).** | 3.2.0 |
| `spark.sql.adaptive.coalescePartitions.minPartitionSize` | 1MB | The minimum size of shuffle partitions after coalescing. This is useful when the target size is ignored during partition coalescing, which is the default case. | 3.2.0 |
| `spark.sql.adaptive.coalescePartitions.initialPartitionNum` | (none) | The initial number of shuffle partitions before coalescing. If not set, it equals to `spark.sql.shuffle.partitions`. This configuration only has an effect when `spark.sql.adaptive.enabled` and `spark.sql.adaptive.coalescePartitions.enabled` are both enabled. | 3.0.0 |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64 MB | The advisory size in bytes of the shuffle partition during adaptive optimization (when `spark.sql.adaptive.enabled` is true). It takes effect when Spark coalesces small shuffle partitions or splits skewed shuffle partition. | 3.0.0 |

### 3.6.2 Splitting skewed shuffle partitions

Verbatim table from `s4_sql-performance-tuning`:

| Property Name | Default | Meaning | Since Version |
| --- | --- | --- | --- |
| `spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled` | true | When true and `spark.sql.adaptive.enabled` is true, Spark will optimize the skewed shuffle partitions in RebalancePartitions and split them to smaller ones according to the target size (specified by `spark.sql.adaptive.advisoryPartitionSizeInBytes`), to avoid data skew. | 3.2.0 |
| `spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor` | 0.2 | A partition will be merged during splitting if its size is small than this factor multiply `spark.sql.adaptive.advisoryPartitionSizeInBytes`. | 3.3.0 |

### 3.6.3 Converting sort-merge join to broadcast join

> "AQE converts sort-merge join to broadcast hash join when the runtime statistics of any join side are smaller than the adaptive broadcast hash join threshold. This is not as efficient as planning a broadcast hash join in the first place, but it's better than continuing the sort-merge join, as we can avoid sorting both join sides and read shuffle files locally to save network traffic (provided `spark.sql.adaptive.localShuffleReader.enabled` is true)." — `s4_sql-performance-tuning`

Verbatim table from `s4_sql-performance-tuning`:

| Property Name | Default | Meaning | Since Version |
| --- | --- | --- | --- |
| `spark.sql.adaptive.autoBroadcastJoinThreshold` | (none) | Configures the maximum size in bytes for a table that will be broadcast to all worker nodes when performing a join. By setting this value to -1, broadcasting can be disabled. The default value is the same as `spark.sql.autoBroadcastJoinThreshold`. Note that, this config is used only in adaptive framework. | 3.2.0 |
| `spark.sql.adaptive.localShuffleReader.enabled` | true | When true and `spark.sql.adaptive.enabled` is true, Spark tries to use local shuffle reader to read the shuffle data when the shuffle partitioning is not needed, for example, after converting sort-merge join to broadcast-hash join. | 3.0.0 |

### 3.6.4 Converting sort-merge join to shuffled hash join

> "AQE converts sort-merge join to shuffled hash join when all post shuffle partitions are smaller than the threshold configured in `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold`." — `s4_sql-performance-tuning`

Verbatim table from `s4_sql-performance-tuning`:

| Property Name | Default | Meaning | Since Version |
| --- | --- | --- | --- |
| `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold` | 0 | Configures the maximum size in bytes per partition that can be allowed to build local hash map. If this value is not smaller than `spark.sql.adaptive.advisoryPartitionSizeInBytes` and all the partition sizes are not larger than this config, join selection prefers to use shuffled hash join instead of sort merge join regardless of the value of `spark.sql.join.preferSortMergeJoin`. | 3.2.0 |

### 3.6.5 Optimizing Skew Join

> "Data skew can severely downgrade the performance of join queries. This feature dynamically handles skew in sort-merge join by splitting (and replicating if needed) skewed tasks into roughly evenly sized tasks. It takes effect when both `spark.sql.adaptive.enabled` and `spark.sql.adaptive.skewJoin.enabled` configurations are enabled." — `s4_sql-performance-tuning`

Verbatim table from `s4_sql-performance-tuning`:

| Property Name | Default | Meaning | Since Version |
| --- | --- | --- | --- |
| `spark.sql.adaptive.skewJoin.enabled` | true | When true and `spark.sql.adaptive.enabled` is true, Spark dynamically handles skew in sort-merge join by splitting (and replicating if needed) skewed partitions. | 3.0.0 |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | 5.0 | A partition is considered as skewed if its size is larger than this factor multiplying the median partition size and also larger than `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes`. | 3.0.0 |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256MB | A partition is considered as skewed if its size in bytes is larger than this threshold and also larger than `spark.sql.adaptive.skewJoin.skewedPartitionFactor` multiplying the median partition size. Ideally, this config should be set larger than `spark.sql.adaptive.advisoryPartitionSizeInBytes`. | 3.0.0 |
| `spark.sql.adaptive.forceOptimizeSkewedJoin` | false | When true, force enable OptimizeSkewedJoin, which is an adaptive rule to optimize skewed joins to avoid straggler tasks, even if it introduces extra shuffle. | 3.3.0 |

### 3.6.6 Advanced Customization

> "You can control the details of how AQE works by providing your own cost evaluator class or by excluding AQE optimizer rules." — `s4_sql-performance-tuning`

Verbatim table from `s4_sql-performance-tuning`:

| Property Name | Default | Meaning | Since Version |
| --- | --- | --- | --- |
| `spark.sql.adaptive.optimizer.excludedRules` | (none) | Configures a list of rules to be disabled in the adaptive optimizer, in which the rules are specified by their rule names and separated by comma. The optimizer will log the rules that have indeed been excluded. | 3.1.0 |
| `spark.sql.adaptive.customCostEvaluatorClass` | (none) | The custom cost evaluator class to be used for adaptive execution. If not being set, Spark will use its own `SimpleCostEvaluator` by default. | 3.2.0 |

## 3.7 Storage Partition Join

> "Storage Partition Join (SPJ) is an optimization technique in Spark SQL that makes use the existing storage layout to avoid the shuffle phase." — `s4_sql-performance-tuning`

> "This is a generalization of the concept of Bucket Joins, which is only applicable for bucketed tables, to tables partitioned by functions registered in FunctionCatalog. Storage Partition Joins are currently supported for compatible V2 DataSources." — `s4_sql-performance-tuning`

> "The following SQL properties enable Storage Partition Join in different join queries with various optimizations." — `s4_sql-performance-tuning`

Verbatim table from `s4_sql-performance-tuning`:

| Property Name | Default | Meaning | Since Version |
| --- | --- | --- | --- |
| `spark.sql.sources.v2.bucketing.enabled` | true | When true, try to eliminate shuffle by using the partitioning reported by a compatible V2 data source. | 3.3.0 |
| `spark.sql.sources.v2.bucketing.pushPartValues.enabled` | true | When enabled, try to eliminate shuffle if one side of the join has missing partition values from the other side. This config requires `spark.sql.sources.v2.bucketing.enabled` to be true. | 3.4.0 |
| `spark.sql.requireAllClusterKeysForCoPartition` | true | When true, require the join or MERGE keys to be same and in the same order as the partition keys to eliminate shuffle. Hence, set to **false** in this situation to eliminate shuffle. | 3.4.0 |
| `spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled` | false | When true, and when the join is not a full outer join, enable skew optimizations to handle partitions with large amounts of data when avoiding shuffle. One side will be chosen as the big table based on table statistics, and the splits on this side will be partially-clustered. The splits of the other side will be grouped and replicated to match. This config requires both `spark.sql.sources.v2.bucketing.enabled` and `spark.sql.sources.v2.bucketing.pushPartValues.enabled` to be true. | 3.4.0 |
| `spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys.enabled` | false | When enabled, try to avoid shuffle if join or MERGE condition does not include all partition columns. This config requires both `spark.sql.sources.v2.bucketing.enabled` and `spark.sql.sources.v2.bucketing.pushPartValues.enabled` to be true, and `spark.sql.requireAllClusterKeysForCoPartition` to be false. | 4.0.0 |
| `spark.sql.sources.v2.bucketing.allowCompatibleTransforms.enabled` | false | When enabled, try to avoid shuffle if partition transforms are compatible but not identical. This config requires both `spark.sql.sources.v2.bucketing.enabled` and `spark.sql.sources.v2.bucketing.pushPartValues.enabled` to be true. | 4.0.0 |
| `spark.sql.sources.v2.bucketing.shuffle.enabled` | false | When enabled, try to avoid shuffle on one side of the join, by recognizing the partitioning reported by a V2 data source on the other side. | 4.0.0 |

> "If Storage Partition Join is performed, the query plan will not contain Exchange nodes prior to the join." — `s4_sql-performance-tuning`

> "The following example uses Iceberg, a Spark V2 DataSource that supports Storage Partition Join." — `s4_sql-performance-tuning`

Verbatim code block from `s4_sql-performance-tuning`:

```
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

---

# Part 4 — Structured Streaming Performance Tips  (source: `s4_streaming-perf-tips`)

## 4.1 Asynchronous Progress Tracking

### 4.1.1 What is it?

> "Asynchronous progress tracking allows streaming queries to checkpoint progress asynchronously and in parallel to the actual data processing within a micro-batch, reducing latency associated with maintaining the offset log and commit log." — `s4_streaming-perf-tips`

### 4.1.2 How does it work?

> "Structured Streaming relies on persisting and managing offsets as progress indicators for query processing. Offset management operation directly impacts processing latency, because no data processing can occur until these operations are complete. Asynchronous progress tracking enables streaming queries to checkpoint progress without being impacted by these offset management operations." — `s4_streaming-perf-tips`

### 4.1.3 How to use it?

> "The code snippet below provides an example of how to use this feature:" — `s4_streaming-perf-tips`

Verbatim code block from `s4_streaming-perf-tips`:

```scala
val stream = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "host1:port1,host2:port2")
      .option("subscribe", "in")
      .load()
val query = stream.writeStream
     .format("kafka")
     .option("topic", "out")
     .option("checkpointLocation", "/tmp/checkpoint")
     .option("asyncProgressTrackingEnabled", "true")
     .start()
```

> "The table below describes the configurations for this feature and default values associated with them." — `s4_streaming-perf-tips`

Verbatim table from `s4_streaming-perf-tips`:

| Option | Value | Default | Description |
| --- | --- | --- | --- |
| `asyncProgressTrackingEnabled` | true/false | false | enable or disable asynchronous progress tracking |
| `asyncProgressTrackingCheckpointIntervalMs` | millisecond | 1000 | the interval in which we commit offsets and completion commits |

### 4.1.4 Limitations

> "The initial version of the feature has the following limitations:" — `s4_streaming-perf-tips`

> "Asynchronous progress tracking is only supported in stateless queries using Kafka Sink" — `s4_streaming-perf-tips`

> "Exactly once end-to-end processing will not be supported with this asynchronous progress tracking because offset ranges for batch can be changed in case of failure. Though many sinks, such as Kafka sink, do not support writing exactly once anyways." — `s4_streaming-perf-tips`

### 4.1.5 Switching the setting off

> "Turning the async progress tracking off may cause the following exception to be thrown" — `s4_streaming-perf-tips`

Verbatim from `s4_streaming-perf-tips`:

```
java.lang.IllegalStateException: batch x doesn't exist
```

> "Also the following error message may be printed in the driver logs:" — `s4_streaming-perf-tips`

Verbatim from `s4_streaming-perf-tips`:

```
The offset log for batch x doesn't exist, which is required to restart the query from the latest batch x from the offset log. Please ensure there are two subsequent offset logs available for the latest batch via manually deleting the offset file(s). Please also ensure the latest batch for commit log is equal or one batch earlier than the latest batch for offset log.
```

> "This is caused by the fact that when async progress tracking is enabled, the framework will not checkpoint progress for every batch as would be done if async progress tracking is not used. To solve this problem simply re-enable 'asyncProgressTrackingEnabled' and set 'asyncProgressTrackingCheckpointIntervalMs' to 0 and run the streaming query until at least two micro-batches have been processed. Async progress tracking can be now safely disabled and restarting query should proceed normally." — `s4_streaming-perf-tips`

## 4.2 Continuous Processing  *[Experimental]*

> "**Continuous processing** is a new, experimental streaming execution mode introduced in Spark 2.3 that enables low (~1 ms) end-to-end latency with at-least-once fault-tolerance guarantees. Compare this with the default *micro-batch processing* engine which can achieve exactly-once guarantees but achieve latencies of ~100ms at best. For some types of queries (discussed below), you can choose which mode to execute them in without modifying the application logic (i.e. without changing the DataFrame/Dataset operations)." — `s4_streaming-perf-tips`

> "To run a supported query in continuous processing mode, all you need to do is specify a **continuous trigger** with the desired checkpoint interval as a parameter. For example," — `s4_streaming-perf-tips`

Verbatim code blocks from `s4_streaming-perf-tips`:

```python
spark \
  .readStream \
  .format("kafka") \
  .option("kafka.bootstrap.servers", "host1:port1,host2:port2") \
  .option("subscribe", "topic1") \
  .load() \
  .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)") \
  .writeStream \
  .format("kafka") \
  .option("kafka.bootstrap.servers", "host1:port1,host2:port2") \
  .option("topic", "topic1") \
  .trigger(continuous="1 second") \     # only change in query
  .start()
```

```scala
import org.apache.spark.sql.streaming.Trigger

spark
  .readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "host1:port1,host2:port2")
  .option("subscribe", "topic1")
  .load()
  .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
  .writeStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "host1:port1,host2:port2")
  .option("topic", "topic1")
  .trigger(Trigger.Continuous("1 second"))  // only change in query
  .start()
```

```java
import org.apache.spark.sql.streaming.Trigger;

spark
  .readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "host1:port1,host2:port2")
  .option("subscribe", "topic1")
  .load()
  .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
  .writeStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "host1:port1,host2:port2")
  .option("topic", "topic1")
  .trigger(Trigger.Continuous("1 second"))  // only change in query
  .start();
```

> "A checkpoint interval of 1 second means that the continuous processing engine will record the progress of the query every second. The resulting checkpoints are in a format compatible with the micro-batch engine, hence any query can be restarted with any trigger. For example, a supported query started with the micro-batch mode can be restarted in continuous mode, and vice versa. Note that any time you switch to continuous mode, you will get at-least-once fault-tolerance guarantees." — `s4_streaming-perf-tips`

### 4.2.1 Supported Queries

> "As of Spark 2.4, only the following type of queries are supported in the continuous processing mode." — `s4_streaming-perf-tips`

> "*Operations*: Only map-like Dataset/DataFrame operations are supported in continuous mode, that is, only projections (`select`, `map`, `flatMap`, `mapPartitions`, etc.) and selections (`where`, `filter`, etc.). All SQL functions are supported except aggregation functions (since aggregations are not yet supported), `current_timestamp()` and `current_date()` (deterministic computations using time is challenging)." — `s4_streaming-perf-tips`

> "*Sources*: Kafka source: All options are supported. Rate source: Good for testing. Only options that are supported in the continuous mode are `numPartitions` and `rowsPerSecond`." — `s4_streaming-perf-tips`

> "*Sinks*: Kafka sink: All options are supported. Memory sink: Good for debugging. Console sink: Good for debugging. All options are supported. Note that the console will print every checkpoint interval that you have specified in the continuous trigger." — `s4_streaming-perf-tips`

> "While the console sink is good for testing, the end-to-end low-latency processing can be best observed with Kafka as the source and sink, as this allows the engine to process the data and make the results available in the output topic within milliseconds of the input data being available in the input topic." — `s4_streaming-perf-tips`

### 4.2.2 Caveats

> "Continuous processing engine launches multiple long-running tasks that continuously read data from sources, process it and continuously write to sinks. The number of tasks required by the query depends on how many partitions the query can read from the sources in parallel. **Therefore, before starting a continuous processing query, you must ensure there are enough cores in the cluster to all the tasks in parallel. For example, if you are reading from a Kafka topic that has 10 partitions, then the cluster must have at least 10 cores for the query to make progress.**" — `s4_streaming-perf-tips`

> "Stopping a continuous processing stream may produce spurious task termination warnings. These can be safely ignored." — `s4_streaming-perf-tips`

> "There are currently no automatic retries of failed tasks. Any failure will lead to the query being stopped and it needs to be manually restarted from the checkpoint." — `s4_streaming-perf-tips`

---

# Part 5 — Structured Streaming Additional Information  (source: `s4_streaming-additional`)

## 5.1 Miscellaneous Notes — configurations that cannot be changed after a query has run

> "Several configurations are not modifiable after the query has run. To change them, discard the checkpoint and start a new query. These configurations include:" — `s4_streaming-additional`

### 5.1.1 `spark.sql.shuffle.partitions`

> "This is due to the physical partitioning of state: state is partitioned via applying hash function to key, hence the number of partitions for state should be unchanged." — `s4_streaming-additional`

> "If you want to run fewer tasks for stateful operations, `coalesce` would help with avoiding unnecessary repartitioning. After `coalesce`, the number of (reduced) tasks will be kept unless another shuffle happens." — `s4_streaming-additional`

### 5.1.2 `spark.sql.streaming.stateStore.providerClass`

> "To read the previous state of the query properly, the class of state store provider should be unchanged." — `s4_streaming-additional`

### 5.1.3 `spark.sql.streaming.multipleWatermarkPolicy`

> "Modification of this would lead inconsistent watermark value when query contains multiple watermarks, hence the policy should be unchanged." — `s4_streaming-additional`

## 5.2 What this page does NOT contain (verbatim observation)

The "Additional Information" page also lists Further Reading, Talks, and a Migration Guide pointer. Those are link lists pointing to third-party blogs and conference talks — not technical content from Spark itself — so they are intentionally omitted from this single-source extraction. The full link list is at: `https://spark.apache.org/docs/latest/streaming/additional-information.html`

<div style="background-color: #FFFDE7; border-left: 6px solid #FDD835; padding: 15px; margin: 10px 0; border-radius: 4px; color: #5D4037;">
  <strong style="color: #F57F17;">⚠️ IMPORTANT NOTE — what the 5 sources do NOT cover</strong><br>
  These five Spark 4.1.1 pages do not contain content on the following commonly-asked topics. If you need them, fetch from other Spark pages (the user has restricted this document to these five sources only):
  <ul>
    <li>Driver / executor process model and roles (covered in <code>cluster-overview.html</code>, not in our 5 sources)</li>
    <li>Stage / Job / Task definitions and the DAGScheduler (covered in <code>cluster-overview.html</code> and <code>rdd-programming-guide.html</code>)</li>
    <li>Spark UI tabs and how to read each (covered in <code>web-ui.html</code>)</li>
    <li>External shuffle service / dynamic allocation (covered in <code>configuration.html</code>)</li>
    <li>Stateful streaming details — watermarks, output modes, state stores, the streaming query lifecycle (covered in <code>streaming/index.html</code> and <code>streaming/apis-on-dataframes-and-datasets.html</code>)</li>
    <li>Kafka source/sink option details (covered in <code>streaming/structured-streaming-kafka-integration.html</code>)</li>
  </ul>
</div>

---

# Appendix — Default values cheat sheet (consolidated, all from the 5 sources)

Every row below has its source page in the right column. Every value is exact, verbatim from the cited page.

| Property / Recommendation | Value | From |
| --- | --- | --- |
| Local disks per node | 4-8 disks, no RAID | `s4_hardware-provisioning` |
| Memory per machine | 8 GiB – hundreds of GiB | `s4_hardware-provisioning` |
| Memory allocated to Spark | at most 75% (rest for OS + buffer cache) | `s4_hardware-provisioning` |
| JVM RAM ceiling | "does not always behave well with more than 200 GiB" | `s4_hardware-provisioning` |
| Network | 10 Gigabit or higher | `s4_hardware-provisioning` |
| CPU cores per machine | at least 8-16 | `s4_hardware-provisioning` |
| `spark.memory.fraction` | 0.6 (of heap − 300 MiB) | `s4_tuning` |
| `spark.memory.storageFraction` | 0.5 (of M) | `s4_tuning` |
| Reserved system memory | 300 MiB | `s4_tuning` |
| Java object header size | "about 16 bytes" | `s4_tuning` |
| Java String overhead | "about 40 bytes" + 2 bytes/char (UTF-16) | `s4_tuning` |
| Kryo speedup over Java serialization | "often as much as 10x" | `s4_tuning` |
| Compressed-oops threshold | "less than 32 GiB of RAM" → `-XX:+UseCompressedOops` | `s4_tuning` |
| Default GC since Spark 4.0.0 | JDK 17 + G1GC | `s4_tuning` |
| Young-generation sizing | `-Xmn=4/3*E` | `s4_tuning` |
| Eden sizing example | `4*3*128MiB` (HDFS 128 MiB blocks, 3-4 tasks) | `s4_tuning` |
| Parallelism recommendation | 2-3 tasks per CPU core | `s4_tuning` |
| Min usable task length | "as short as 200 ms" | `s4_tuning` |
| Worth-optimizing task closure size | > "about 20 KiB" | `s4_tuning` |
| `spark.hadoop.mapreduce.input.fileinputformat.list-status.num-threads` | default 1 | `s4_tuning` |
| `spark.sql.inMemoryColumnarStorage.compressed` | true | `s4_sql-performance-tuning` |
| `spark.sql.inMemoryColumnarStorage.batchSize` | 10000 | `s4_sql-performance-tuning` |
| `spark.sql.files.maxPartitionBytes` | 134217728 (128 MB) | `s4_sql-performance-tuning` |
| `spark.sql.files.openCostInBytes` | 4194304 (4 MB) | `s4_sql-performance-tuning` |
| `spark.sql.files.minPartitionNum` | Default Parallelism | `s4_sql-performance-tuning` |
| `spark.sql.files.maxPartitionNum` | None | `s4_sql-performance-tuning` |
| `spark.sql.shuffle.partitions` | 200 | `s4_sql-performance-tuning` |
| `spark.sql.sources.parallelPartitionDiscovery.threshold` | 32 | `s4_sql-performance-tuning` |
| `spark.sql.sources.parallelPartitionDiscovery.parallelism` | 10000 | `s4_sql-performance-tuning` |
| `spark.sql.autoBroadcastJoinThreshold` | 10485760 (10 MB) | `s4_sql-performance-tuning` |
| `spark.sql.broadcastTimeout` | 300 seconds | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.enabled` | true (default since 3.2) | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.coalescePartitions.enabled` | true | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.coalescePartitions.parallelismFirst` | true | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.coalescePartitions.minPartitionSize` | 1MB | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64 MB | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled` | true | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor` | 0.2 | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.autoBroadcastJoinThreshold` | (none — defaults to `spark.sql.autoBroadcastJoinThreshold`) | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.localShuffleReader.enabled` | true | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold` | 0 | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.skewJoin.enabled` | true | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | 5.0 | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256MB | `s4_sql-performance-tuning` |
| `spark.sql.adaptive.forceOptimizeSkewedJoin` | false | `s4_sql-performance-tuning` |
| `spark.sql.sources.v2.bucketing.enabled` | true | `s4_sql-performance-tuning` |
| `spark.sql.sources.v2.bucketing.pushPartValues.enabled` | true | `s4_sql-performance-tuning` |
| `spark.sql.requireAllClusterKeysForCoPartition` | true | `s4_sql-performance-tuning` |
| `asyncProgressTrackingEnabled` | false | `s4_streaming-perf-tips` |
| `asyncProgressTrackingCheckpointIntervalMs` | 1000 (ms) | `s4_streaming-perf-tips` |
| Continuous-processing target latency | "~1 ms end-to-end" | `s4_streaming-perf-tips` |
| Default micro-batch latency | "~100ms at best" | `s4_streaming-perf-tips` |
| Cores required for continuous processing | "at least [as many cores as] partitions" (e.g. 10 Kafka partitions → 10 cores) | `s4_streaming-perf-tips` |
| Configs that need a new checkpoint to change | `spark.sql.shuffle.partitions`, `spark.sql.streaming.stateStore.providerClass`, `spark.sql.streaming.multipleWatermarkPolicy` | `s4_streaming-additional` |

---

## End of document

This file was assembled by extracting verbatim text from the five URLs listed at the top, in the order: hardware-provisioning → tuning → sql-performance-tuning → streaming/performance-tips → streaming/additional-information. No other source contributed.