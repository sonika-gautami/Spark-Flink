## 9 — Production-Critical Spark Configurations (Official Doc Wording + Example Values)

```text
spark
├── driver
│   ├── spark.driver.memory
│   │   → "Amount of memory to use for the driver process"
│   │   → Production impact:
│   │     Driver OOMs usually happen during collect(), broadcast planning,
│   │     metadata-heavy jobs, or huge DAG generation.
│   │   → Common examples:
│   │     spark.driver.memory=4g
│   │     spark.driver.memory=16g
│   │
│   ├── spark.driver.maxResultSize
│   │   → "Limit of total size of serialized results of all partitions"
│   │   → Production impact:
│   │     Protects driver from huge collect()/toPandas() explosions.
│   │   → Common examples:
│   │     spark.driver.maxResultSize=1g
│   │     spark.driver.maxResultSize=2g
│   │
│   ├── spark.driver.cores
│   │   → "Number of cores to use for the driver process"
│   │   → Production impact:
│   │     Impacts scheduling throughput and query planning parallelism.
│   │   → Common examples:
│   │     spark.driver.cores=1
│   │     spark.driver.cores=4
│   │
│   └── spark.driver.extraJavaOptions
│       → "A string of extra JVM options to pass to the driver"
│       → Production impact:
│       → Used for GC tuning, JFR profiling, heap dumps, GC logs.
│       → Common examples:
│         spark.driver.extraJavaOptions=-XX:+UseG1GC
│         spark.driver.extraJavaOptions=-XX:+HeapDumpOnOutOfMemoryError
│
├── executor
│   ├── spark.executor.instances
│   │   → "The number of executors for static allocation"
│   │   → Production impact:
│   │     Controls total cluster parallelism and capacity.
│   │   → Common examples:
│   │     spark.executor.instances=10
│   │     spark.executor.instances=200
│   │
│   ├── spark.executor.memory
│   │   → "Amount of memory to use per executor process"
│   │   → Production impact:
│   │     Core tuning parameter for shuffle, caching, joins, aggregations.
│   │   → Common examples:
│   │     spark.executor.memory=4g
│   │     spark.executor.memory=16g
│   │
│   ├── spark.executor.memoryOverhead
│   │   → "Additional memory includes PySpark executor memory and memory used by other non-executor processes"
│   │   → Production impact:
│   │     Prevents Kubernetes/YARN container OOM kills.
│   │   → Common examples:
│   │     spark.executor.memoryOverhead=512m
│   │     spark.executor.memoryOverhead=2g
│   │
│   ├── spark.executor.cores
│   │   → "The number of cores to use on each executor"
│   │   → Production impact:
│   │     Too many cores per executor increases GC pauses and contention.
│   │   → Common examples:
│   │     spark.executor.cores=4
│   │     spark.executor.cores=8
│   │
│   ├── spark.executor.pyspark.memory
│   │   → "The amount of memory to be allocated to PySpark"
│   │   → Production impact:
│   │     Critical for Pandas UDFs and Python-heavy ETL.
│   │   → Common examples:
│   │     spark.executor.pyspark.memory=1g
│   │
│   ├── spark.executor.heartbeatInterval
│   │   → "Interval between each executor's heartbeats to the driver"
│   │   → Production impact:
│   │     Prevents executor lost errors under GC/network pauses.
│   │   → Default example:
│   │     spark.executor.heartbeatInterval=10s
│   │
│   └── spark.executor.extraJavaOptions
│       → "A string of extra JVM options to pass to executors"
│       → Production impact:
│       → Used heavily for GC tuning and production diagnostics.
│       → Common examples:
│         spark.executor.extraJavaOptions=-XX:+UseG1GC
│         spark.executor.extraJavaOptions=-XX:InitiatingHeapOccupancyPercent=35
│
├── dynamicAllocation
│   ├── spark.dynamicAllocation.enabled
│   │   → "Whether to use dynamic resource allocation"
│   │   → Production impact:
│   │     Enables workload-aware cluster auto-scaling.
│   │   → Common examples:
│   │     spark.dynamicAllocation.enabled=true
│   │
│   ├── spark.dynamicAllocation.minExecutors
│   │   → "Lower bound for the number of executors"
│   │   → Production impact:
│   │     Prevents excessive scale-down.
│   │   → Common examples:
│   │     spark.dynamicAllocation.minExecutors=2
│   │
│   ├── spark.dynamicAllocation.maxExecutors
│   │   → "Upper bound for the number of executors"
│   │   → Production impact:
│   │     Prevents runaway infrastructure usage.
│   │   → Common examples:
│   │     spark.dynamicAllocation.maxExecutors=500
│   │
│   ├── spark.dynamicAllocation.executorIdleTimeout
│   │   → "If dynamic allocation is enabled and an executor has been idle"
│   │   → Production impact:
│   │     Main cost-saving parameter for auto-scaling.
│   │   → Common examples:
│   │     spark.dynamicAllocation.executorIdleTimeout=60s
│   │
│   └── spark.dynamicAllocation.shuffleTracking.enabled
│       → "Enables shuffle file tracking for executors"
│       → Production impact:
│       → Removes dependency on external shuffle service.
│       → Common examples:
│         spark.dynamicAllocation.shuffleTracking.enabled=true
│
├── sql
│   ├── spark.sql.shuffle.partitions
│   │   → "Configures the number of partitions to use when shuffling data"
│   │   → Production impact:
│   │     Most commonly tuned Spark SQL config.
│   │   → Common examples:
│   │     spark.sql.shuffle.partitions=200
│   │     spark.sql.shuffle.partitions=2000
│   │
│   ├── spark.sql.autoBroadcastJoinThreshold
│   │   → "Configures the maximum size in bytes for a table that will be broadcast"
│   │   → Production impact:
│   │     Controls broadcast vs shuffle join selection.
│   │   → Default example:
│   │     spark.sql.autoBroadcastJoinThreshold=10MB
│   │
│   ├── spark.sql.broadcastTimeout
│   │   → "Timeout in seconds for the broadcast wait time"
│   │   → Production impact:
│   │     Large dimension table broadcasts often require tuning.
│   │   → Default example:
│   │     spark.sql.broadcastTimeout=300
│   │
│   ├── spark.sql.files.maxPartitionBytes
│   │   → "Maximum number of bytes to pack into a single partition"
│   │   → Production impact:
│   │     Strongly impacts file scan parallelism.
│   │   → Default example:
│   │     spark.sql.files.maxPartitionBytes=128MB
│   │
│   ├── spark.sql.adaptive.enabled
│   │   → "When true, enable adaptive query execution"
│   │   → Production impact:
│   │     One of the biggest Spark SQL performance improvements.
│   │   → Common examples:
│   │     spark.sql.adaptive.enabled=true
│   │
│   ├── spark.sql.adaptive.coalescePartitions.enabled
│   │   → "Spark will coalesce contiguous shuffle partitions"
│   │   → Production impact:
│   │     Prevents tiny-task explosion after filtering.
│   │   → Common examples:
│   │     spark.sql.adaptive.coalescePartitions.enabled=true
│   │
│   ├── spark.sql.adaptive.skewJoin.enabled
│   │   → "Spark dynamically handles skew in shuffled join"
│   │   → Production impact:
│   │     Extremely important for skew-heavy pipelines.
│   │   → Common examples:
│   │     spark.sql.adaptive.skewJoin.enabled=true
│   │
│   ├── spark.sql.cbo.enabled
│   │   → "Enables cost-based optimization"
│   │   → Production impact:
│   │     Allows optimizer decisions using table statistics.
│   │   → Common examples:
│   │     spark.sql.cbo.enabled=true
│   │
│   ├── spark.sql.execution.arrow.pyspark.enabled
│   │   → "Make use of Apache Arrow for columnar data transfers"
│   │   → Production impact:
│   │     Massive speedup for Pandas/PySpark interop.
│   │   → Common examples:
│   │     spark.sql.execution.arrow.pyspark.enabled=true
│   │
│   ├── spark.sql.session.timeZone
│   │   → "The ID of session local timezone"
│   │   → Production impact:
│   │     Prevents timezone correctness bugs across clusters.
│   │   → Common examples:
│   │     spark.sql.session.timeZone=UTC
│   │
│   └── spark.sql.sources.partitionOverwriteMode
│       → "When INSERT OVERWRITE a partitioned data source table"
│       → Production impact:
│       → Critical for safe partition overwrites.
│       → Common examples:
│         spark.sql.sources.partitionOverwriteMode=dynamic
│
├── sql.streaming
│   ├── spark.sql.streaming.checkpointLocation
│   │   → "Default location for storing checkpoint data"
│   │   → Production impact:
│   │     Required for streaming fault tolerance and recovery.
│   │   → Common examples:
│   │     spark.sql.streaming.checkpointLocation=s3://bucket/checkpoints
│   │
│   ├── spark.sql.streaming.metricsEnabled
│   │   → "Whether Dropwizard/Codahale metrics will be reported"
│   │   → Production impact:
│   │     Enables production streaming observability.
│   │   → Common examples:
│   │     spark.sql.streaming.metricsEnabled=true
│   │
│   ├── spark.sql.streaming.stateStore.rocksdb.compactOnCommit
│   │   → Production impact:
│   │     Prevents RocksDB state explosion.
│   │   → Common examples:
│   │     spark.sql.streaming.stateStore.rocksdb.compactOnCommit=true
│   │
│   └── spark.sql.streaming.realTimeMode.enabled
│       → Production impact:
│       → Enables Spark Structured Streaming RTM execution engine.
│       → Common examples:
│         spark.sql.streaming.realTimeMode.enabled=true
│
└── shuffle
    ├── spark.shuffle.compress
    │   → "Whether to compress shuffle output"
    │   → Production impact:
    │     Reduces network transfer and disk IO.
    │   → Default example:
    │     spark.shuffle.compress=true
    │
    ├── spark.shuffle.spill.compress
    │   → "Whether to compress data spilled during shuffles"
    │   → Production impact:
    │     Reduces spill disk usage significantly.
    │   → Default example:
    │     spark.shuffle.spill.compress=true
    │
    ├── spark.shuffle.service.enabled
    │   → "Enables the external shuffle service"
    │   → Production impact:
    │     Historically required for dynamic allocation.
    │   → Common examples:
    │     spark.shuffle.service.enabled=true
    │
    ├── spark.shuffle.push.enabled
    │   → "Whether to use push-based shuffle"
    │   → Production impact:
    │     Reduces reduce-stage fetch overhead.
    │   → Common examples:
    │     spark.shuffle.push.enabled=true
    │
    └── spark.reducer.maxSizeInFlight
        → "Maximum size of map outputs to fetch simultaneously"
        → Production impact:
          Controls shuffle fetch memory pressure.
        → Default example:
          spark.reducer.maxSizeInFlight=48m
```

## Other - Production configs

```text
spark
├── jvm
│   ├── gc
│   │   ├── -XX:+UseG1GC
│   │   │   → Most common production GC for modern Spark workloads
│   │   │   → Better behavior for large heaps and long-running executors
│   │   │
│   │   ├── -XX:InitiatingHeapOccupancyPercent=35
│   │   │   → Starts concurrent GC cycles earlier
│   │   │   → Helps prevent long stop-the-world pauses
│   │   │
│   │   ├── -XX:+HeapDumpOnOutOfMemoryError
│   │   │   → Captures heap dump automatically during OOM failures
│   │   │
│   │   ├── -Xlog:gc*
│   │   │   → Enables detailed GC diagnostics for production debugging
│   │   │
│   │   └── Operational guidance
│   │       → Long GC pauses frequently appear as:
│   │         - ExecutorLostFailure
│   │         - heartbeat timeout
│   │         - shuffle fetch timeout
│   │         - executor decommission
│   │
│   └── placement
│       ├── spark.executor.extraJavaOptions
│       │   → Main location for executor JVM tuning flags
│       │
│       └── spark.driver.extraJavaOptions
│           → Main location for driver JVM tuning flags
│
├── networking
│   ├── timeout-pairing
│   │   ├── spark.executor.heartbeatInterval
│   │   │   → Interval between executor heartbeats to driver
│   │   │
│   │   ├── spark.network.timeout
│   │   │   → Global network timeout for Spark communication
│   │   │
│   │   └── Operational guidance
│   │       → spark.network.timeout must be significantly larger than
│   │         spark.executor.heartbeatInterval
│   │
│   ├── common-production-values
│   │   ├── spark.executor.heartbeatInterval=30s
│   │   └── spark.network.timeout=300s
│   │
│   └── failure-patterns
│       → Incorrect timeout tuning commonly causes:
│         - ExecutorLostFailure
│         - heartbeat timeout
│         - executor disconnects
│         - shuffle fetch failures
│
├── serialization
│   ├── spark.serializer
│   │   ├── Example:
│   │   │   spark.serializer=org.apache.spark.serializer.KryoSerializer
│   │   │
│   │   └── Production impact
│   │       → Smaller serialized objects
│   │       → Lower shuffle IO
│   │       → Reduced network traffic
│   │       → Lower GC pressure
│   │
│   ├── spark.kryoserializer.buffer.max
│   │   ├── Example:
│   │   │   spark.kryoserializer.buffer.max=256m
│   │   │
│   │   └── Production impact
│   │       → Prevents Kryo buffer overflow during large object serialization
│   │
│   └── Operational guidance
│       → KryoSerializer is one of the most common production recommendations
│         for shuffle-heavy workloads
│
├── executor-sizing
│   ├── recommended-heuristics
│   │   ├── 4–8 cores per executor
│   │   ├── Avoid excessively large executors
│   │   └── Prefer more medium executors over fewer huge executors
│   │
│   ├── production-impact
│   │   → Smaller executors generally improve:
│   │     - GC behavior
│   │     - task scheduling fairness
│   │     - skew handling
│   │     - shuffle stability
│   │
│   └── anti-patterns
│       ├── 32+ cores per executor
│       ├── extremely large JVM heaps
│       └── oversized monolithic executors
│
├── memory-model
│   ├── executor-container-memory
│   │   → Real container memory is NOT just executor heap memory
│   │
│   ├── actual-container-memory
│   │   ├── spark.executor.memory
│   │   ├── spark.executor.memoryOverhead
│   │   ├── spark.memory.offHeap.size
│   │   └── spark.executor.pyspark.memory
│   │
│   └── operational-guidance
│       → Many Kubernetes/YARN OOM kills happen because only heap memory
│         was considered during sizing
│
├── aqe
│   ├── recommended-production-defaults
│   │   ├── spark.sql.adaptive.enabled=true
│   │   ├── spark.sql.adaptive.coalescePartitions.enabled=true
│   │   └── spark.sql.adaptive.skewJoin.enabled=true
│   │
│   ├── production-impact
│   │   → AQE dynamically optimizes:
│   │     - skewed joins
│   │     - tiny partitions
│   │     - local shuffle reads
│   │     - runtime partition sizing
│   │
│   └── operational-guidance
│       → Modern Spark deployments almost always enable AQE
│
├── partition-sizing
│   ├── recommended-target
│   │   → Common production target:
│   │     ~128MB–512MB partitions
│   │
│   ├── related-configs
│   │   ├── spark.sql.files.maxPartitionBytes
│   │   ├── spark.sql.shuffle.partitions
│   │   └── spark.sql.adaptive.advisoryPartitionSizeInBytes
│   │
│   ├── undersized-partitions
│   │   → Too many tiny tasks cause:
│   │     - scheduler overhead
│   │     - task launch overhead
│   │     - inefficient CPU utilization
│   │
│   └── oversized-partitions
│       → Very large partitions cause:
│         - executor OOM
│         - skew amplification
│         - long GC pauses
│         - spill-heavy execution
│
├── small-files
│   ├── spark.sql.files.maxPartitionBytes
│   │   → Controls how aggressively files are grouped into scan partitions
│   │
│   ├── spark.sql.files.openCostInBytes
│   │   → Models file-open overhead during partition planning
│   │
│   └── operational-guidance
│       → One of Spark’s most common real-world problems:
│         millions of tiny files causing massive scheduler overhead
│
├── shuffle
│   ├── push-based-shuffle
│   │   ├── spark.shuffle.push.enabled=true
│   │   │
│   │   └── Production impact
│   │       → Helps reduce reduce-stage fetch pressure for massive shuffles
│   │
│   ├── shuffle-compression
│   │   ├── spark.shuffle.compress=true
│   │   └── spark.shuffle.spill.compress=true
│   │
│   └── operational-guidance
│       → Shuffle behavior dominates runtime for most large Spark workloads
│
└── streaming
    ├── state-store-scaling
    │   ├── spark.sql.streaming.stateStore.providerClass
    │   ├── spark.sql.streaming.stateStore.rocksdb.*
    │   │
    │   └── Production impact
    │       → Large aggregations/windowed joins often become state-store bound
    │         rather than CPU bound
    │
    ├── checkpointing
    │   └── spark.sql.streaming.checkpointLocation
    │       → Required for fault tolerance and exactly-once recovery
    │
    └── real-time-mode
        ├── spark.sql.streaming.realTimeMode.enabled
        │   → Enables Spark RTM continuous-style execution
        │
        └── operational-guidance
            → RTM reduces micro-batch scheduling overhead by keeping tasks alive
```
