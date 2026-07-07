# 06 — Performance Tips

> Every tip below is from Spark 4.1.1 documentation only.

## Serialization: Kryo over Java

From **tuning.html** ("Data Serialization"):

> "Spark aims to strike a balance between convenience (allowing you to work with any Java type in your operations) and performance. It provides two serialization libraries:
> - **Java serialization**: By default, Spark serializes objects using Java's `ObjectOutputStream` framework, and can work with any class you create that implements `java.io.Serializable`. You can also control the performance of your serialization more closely by extending `java.io.Externalizable`. Java serialization is flexible but often quite slow, and leads to large serialized formats for many classes.
> - **Kryo serialization**: Spark can also use the Kryo library (version 4) to serialize objects more quickly. **Kryo is significantly faster and more compact than Java serialization (often as much as 10x)**, but does not support all `Serializable` types and requires you to register the classes you'll use in the program in advance for best performance."

> "You can switch to using Kryo by initializing your job with a SparkConf and calling `conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")`. This setting configures the serializer used for not only shuffling data between worker nodes but also when serializing RDDs to disk. **The only reason Kryo is not the default is because of the custom registration requirement, but we recommend trying it in any network-intensive application.** Since Spark 2.0.0, we internally use Kryo serializer when shuffling RDDs with simple types, arrays of simple types, or string type."

> "Spark automatically includes Kryo serializers for the many commonly-used core Scala classes covered in the AllScalaRegistrar from the Twitter chill library."

How to register custom classes (verbatim):

```scala
val conf = new SparkConf().setMaster(...).setAppName(...)
conf.registerKryoClasses(Array(classOf[MyClass1], classOf[MyClass2]))
val sc = new SparkContext(conf)
```

> "If your objects are large, you may also need to increase the `spark.kryoserializer.buffer` config. This value needs to be large enough to hold the *largest* object you will serialize."

> "Finally, if you don't register your custom classes, Kryo will still work, but it will have to store the full class name with each object, which is wasteful."

### Defaults

From **configuration.html** ("Compression and Serialization"):

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.serializer` | `org.apache.spark.serializer.JavaSerializer` | "The default of Java serialization works with any Serializable Java object but is quite slow, so we recommend using `org.apache.spark.serializer.KryoSerializer` and configuring Kryo serialization when speed is necessary." |
| `spark.kryo.referenceTracking` | `true` | "Whether to track references to the same object when serializing data with Kryo, which is necessary if your object graphs have loops and useful for efficiency if they contain multiple copies of the same object. Can be disabled to improve performance if you know this is not the case." |
| `spark.kryo.registrationRequired` | `false` | "Whether to require registration with Kryo. If set to 'true', Kryo will throw an exception if an unregistered class is serialized. If set to false (the default), Kryo will write unregistered class names along with each object. Writing class names can cause significant performance overhead, so enabling this option can enforce strictly that a user has not omitted classes from registration." |
| `spark.kryo.unsafe` | `true` | "Whether to use unsafe based Kryo serializer. Can be substantially faster by using Unsafe Based IO." |
| `spark.kryoserializer.buffer.max` | `64m` | "Maximum allowable size of Kryo serialization buffer, in MiB unless otherwise specified. This must be larger than any object you attempt to serialize and must be less than 2048m." |
| `spark.kryoserializer.buffer` | `64k` | "Initial size of Kryo's serialization buffer, in KiB unless otherwise specified. Note that there will be one buffer *per core* on each worker. This buffer will grow up to `spark.kryoserializer.buffer.max` if needed." |
| `spark.rdd.compress` | `false` | "Whether to compress serialized RDD partitions (e.g. for `StorageLevel.MEMORY_ONLY_SER` in Java and Scala or `StorageLevel.MEMORY_ONLY` in Python). Can save substantial space at the cost of some extra CPU time." |

## Java object overhead — why serialized storage helps

From **tuning.html** ("Memory Tuning"):

> "By default, Java objects are fast to access, but can easily consume a factor of 2-5x more space than the 'raw' data inside their fields. This is due to several reasons:
> - Each distinct Java object has an 'object header', which is about 16 bytes and contains information such as a pointer to its class. For an object with very little data in it (say one `Int` field), this can be bigger than the data.
> - Java `String`s have about 40 bytes of overhead over the raw string data (since they store it in an array of `Char`s and keep extra data such as the length), and store each character as *two* bytes due to `String`'s internal usage of UTF-16 encoding. Thus a 10-character string can easily consume 60 bytes.
> - Common collection classes, such as `HashMap` and `LinkedList`, use linked data structures, where there is a 'wrapper' object for each entry (e.g. `Map.Entry`). This object not only has a header, but also pointers (typically 8 bytes each) to the next object in the list.
> - Collections of primitive types often store them as 'boxed' objects such as `java.lang.Integer`."

## Tuning data structures

From **tuning.html** ("Tuning Data Structures"):

> "The first way to reduce memory consumption is to avoid the Java features that add overhead, such as pointer-based data structures and wrapper objects. There are several ways to do this:
> 1. Design your data structures to prefer arrays of objects, and primitive types, instead of the standard Java or Scala collection classes (e.g. `HashMap`). The fastutil library provides convenient collection classes for primitive types that are compatible with the Java standard library.
> 2. Avoid nested structures with a lot of small objects and pointers when possible.
> 3. Consider using numeric IDs or enumeration objects instead of strings for keys.
> 4. If you have less than 32 GiB of RAM, set the JVM flag `-XX:+UseCompressedOops` to make pointers be four bytes instead of eight. You can add these options in `spark-env.sh`."

## Serialized RDD storage

From **tuning.html** ("Serialized RDD Storage"):

> "When your objects are still too large to efficiently store despite this tuning, a much simpler way to reduce memory usage is to store them in *serialized* form, using the serialized StorageLevels in the RDD persistence API, such as `MEMORY_ONLY_SER`. Spark will then store each RDD partition as one large byte array. The only downside of storing data in serialized form is slower access times, due to having to deserialize each object on the fly. **We highly recommend using Kryo if you want to cache data in serialized form**, as it leads to much smaller sizes than Java serialization (and certainly than raw Java objects)."

## Caching SQL/DataFrame data

From **sql-performance-tuning.html** ("Caching Data"):

> "Spark SQL can cache tables using an in-memory columnar format by calling `spark.catalog.cacheTable("tableName")` or `dataFrame.cache()`. Then Spark SQL will scan only required columns and will automatically tune compression to minimize memory usage and GC pressure. You can call `spark.catalog.uncacheTable("tableName")` or `dataFrame.unpersist()` to remove the table from memory."

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.inMemoryColumnarStorage.compressed` | `true` | "When set to true, Spark SQL will automatically select a compression codec for each column based on statistics of the data." (since 1.0.1) |
| `spark.sql.inMemoryColumnarStorage.batchSize` | `10000` | "Controls the size of batches for columnar caching. Larger batch sizes can improve memory utilization and compression, but risk OOMs when caching data." (since 1.1.1) |

From **configuration.html** ("Spark SQL"):

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.defaultCacheStorageLevel` | `MEMORY_AND_DISK` | "The default storage level of `dataset.cache()`, `catalog.cacheTable()` and sql query `CACHE TABLE t`." (since 4.0) |

## Broadcast variables

From **tuning.html** ("Broadcasting Large Variables"):

> "Using the broadcast functionality available in `SparkContext` can greatly reduce the size of each serialized task, and the cost of launching a job over a cluster. If your tasks use any large object from the driver program inside of them (e.g. a static lookup table), consider turning it into a broadcast variable. Spark prints the serialized size of each task on the master, so you can look at that to decide whether your tasks are too large; in general, **tasks larger than about 20 KiB are probably worth optimizing.**"

### Broadcast-related defaults

From **configuration.html**:

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.broadcast.blockSize` | `4m` | "Size of each piece of a block for `TorrentBroadcastFactory`, in KiB unless otherwise specified. Too large a value decreases parallelism during broadcast (makes it slower); however, if it is too small, `BlockManager` might take a performance hit." |
| `spark.broadcast.compress` | `true` | "Whether to compress broadcast variables before sending them. Generally a good idea." |
| `spark.broadcast.checksum` | `true` | "Whether to enable checksum for broadcast." |

## Level of parallelism

From **tuning.html** ("Level of Parallelism"):

> "Clusters will not be fully utilized unless you set the level of parallelism for each operation high enough. Spark automatically sets the number of 'map' tasks to run on each file according to its size (though you can control it through optional parameters to `SparkContext.textFile`, etc), and for distributed 'reduce' operations, such as `groupByKey` and `reduceByKey`, it uses the largest parent RDD's number of partitions. You can pass the level of parallelism as a second argument (see the `spark.PairRDDFunctions` documentation), or set the config property `spark.default.parallelism` to change the default. In general, **we recommend 2-3 tasks per CPU core in your cluster.**"

From **configuration.html**:

> `spark.default.parallelism` default: "For distributed shuffle operations like `reduceByKey` and `join`, the largest number of partitions in a parent RDD. For operations like `parallelize` with no parent RDDs, it depends on the cluster manager: Local mode: number of cores on the local machine; Others: total number of cores on all executor nodes or 2, whichever is larger"

> `spark.sql.shuffle.partitions` default: **200**. "Configures the number of partitions to use when shuffling data for joins or aggregations." (sql-performance-tuning.html)

## Parallel listing on input paths (S3 etc.)

From **tuning.html** ("Parallel Listing on Input Paths"):

> "Sometimes you may also need to increase directory listing parallelism when job input has large number of directories, otherwise the process could take a very long time, especially when against object store like S3. If your job works on RDD with Hadoop input formats (e.g., via `SparkContext.sequenceFile`), the parallelism is controlled via `spark.hadoop.mapreduce.input.fileinputformat.list-status.num-threads` (currently default is 1)."

> "For Spark SQL with file-based data sources, you can tune `spark.sql.sources.parallelPartitionDiscovery.threshold` and `spark.sql.sources.parallelPartitionDiscovery.parallelism` to improve listing parallelism."

From **sql-performance-tuning.html**:

| Property | Default | Since |
| --- | --- | --- |
| `spark.sql.sources.parallelPartitionDiscovery.threshold` | `32` | 1.5.0 |
| `spark.sql.sources.parallelPartitionDiscovery.parallelism` | `10000` | 2.1.1 |

## Garbage collection

From **tuning.html** ("Garbage Collection Tuning"):

> "Since 4.0.0, Spark uses JDK 17 by default, which also makes the G1GC garbage collector the default. Note that with large executor heap sizes, it may be important to increase the G1 region size with `-XX:G1HeapRegionSize`."

> "The first step in GC tuning is to collect statistics on how frequently garbage collection occurs and the amount of time spent GC. This can be done by adding `-verbose:gc -XX:+PrintGCDetails -XX:+PrintGCTimeStamps` to the Java options."

> "GC tuning flags for executors can be specified by setting `spark.executor.defaultJavaOptions` or `spark.executor.extraJavaOptions` in a job's configuration."

> "The goal of GC tuning in Spark is to ensure that only long-lived RDDs are stored in the Old generation and that the Young generation is sufficiently sized to store short-lived objects. This will help avoid full GCs to collect temporary objects created during task execution."

> "Some steps which may be useful are:
> - Check if there are too many garbage collections by collecting GC stats. If a full GC is invoked multiple times before a task completes, it means that there isn't enough memory available for executing tasks.
> - If there are too many minor collections but not many major GCs, allocating more memory for Eden would help. You can set the size of the Eden to be an over-estimate of how much memory each task will need. If the size of Eden is determined to be E, then you can set the size of the Young generation using the option `-Xmn=4/3*E`.
> - In the GC stats that are printed, if the OldGen is close to being full, reduce the amount of memory used for caching by lowering `spark.memory.fraction`; it is better to cache fewer objects than to slow down task execution. Alternatively, consider decreasing the size of the Young generation."

> "Our experience suggests that the effect of GC tuning depends on your application and the amount of memory available. There are many more tuning options described online, but at a high level, managing how frequently full GC takes place can help in reducing the overhead."

## Compression codecs

From **configuration.html** ("Compression and Serialization"):

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.io.compression.codec` | `lz4` | "The codec used to compress internal data such as RDD partitions, event log, broadcast variables and shuffle outputs. By default, Spark provides four codecs: `lz4`, `lzf`, `snappy`, and `zstd`." |
| `spark.eventLog.compression.codec` | `zstd` (since 3.0) | "The codec to compress logged events. By default, Spark provides four codecs: `lz4`, `lzf`, `snappy`, and `zstd`." |
| `spark.io.compression.zstd.level` | `1` | "Compression level for Zstd compression codec. Increasing the compression level will result in better compression at the expense of more CPU and memory." |
| `spark.checkpoint.compress` | `true` | "Whether to compress RDD checkpoints. Generally a good idea." |

From **configuration.html** ("Spark SQL"):

| Property | Default | Verbatim |
| --- | --- | --- |
| `spark.sql.parquet.compression.codec` | `snappy` | "Acceptable values include: none, uncompressed, snappy, gzip, lzo, brotli, lz4, lz4_raw, zstd." |
| `spark.sql.orc.compression.codec` | `zstd` | "Acceptable values include: none, uncompressed, snappy, zlib, lzo, zstd, lz4, brotli." |
| `spark.sql.avro.compression.codec` | `snappy` | "Compression codec used in writing of AVRO files. Supported codecs: uncompressed, deflate, snappy, bzip2, xz and zstandard." |

## Anti-patterns Spark 4.1.1 docs explicitly warn about

| Anti-pattern | Source quote |
| --- | --- |
| Using `groupByKey` for aggregation when `reduceByKey` works | rdd-programming-guide.html: *"If you are grouping in order to perform an aggregation (such as a sum or average) over each key, using `reduceByKey` or `aggregateByKey` will yield much better performance."* |
| Large `collect()` on the driver | configuration.html (`spark.driver.maxResultSize`): *"Jobs will be aborted if the total size is above this limit."* |
| Sending a large lookup map as a closure | tuning.html: *"tasks larger than about 20 KiB are probably worth optimizing."* |
| Caching data Java-serialized when it's used many times | tuning.html: *"We highly recommend using Kryo if you want to cache data in serialized form, as it leads to much smaller sizes."* |
| Touching `spark.memory.fraction` without UI evidence | tuning.html: *"Although there are two relevant configurations, the typical user should not need to adjust them as the default values are applicable to most workloads."* |
| Setting `spark.shuffle.io.numConnectionsPerPeer` blindly | configuration.html: *"For clusters with many hard disks and few hosts, this may result in insufficient concurrency to saturate all disks, and so users may consider increasing this value."* (Default: 1.) |

## Summary from Spark's own tuning page

From **tuning.html** ("Summary"):

> "This has been a short guide to point out the main concerns you should know about when tuning a Spark application – most importantly, data serialization and memory tuning. For most programs, switching to Kryo serialization and persisting data in serialized form will solve most common performance issues."

## References

All from `https://spark.apache.org/docs/latest/`:

- `tuning.html` — Data Serialization, Memory Tuning, Tuning Data Structures, Serialized RDD Storage, GC Tuning, Level of Parallelism, Parallel Listing, Broadcasting Large Variables, Summary
- `configuration.html` — every Kryo/compression/broadcast default cited
- `sql-performance-tuning.html` — Caching Data, parallel partition discovery defaults
- `rdd-programming-guide.html` — groupByKey vs reduceByKey note
