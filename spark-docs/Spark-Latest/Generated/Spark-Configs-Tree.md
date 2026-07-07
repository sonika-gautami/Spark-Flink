## 1. spark.driver + spark.executor

```text
spark
├── driver
│   ├── spark.driver.memory
│   │   → JVM heap memory allocated to driver
│   │
│   ├── spark.driver.memoryOverhead
│   │   → Non-heap/off-heap memory reserved for driver container
│   │
│   ├── spark.driver.memoryOverheadFactor
│   │   → Factor used to compute driver overhead memory
│   │
│   ├── spark.driver.cores
│   │   → Number of CPU cores assigned to driver
│   │
│   ├── spark.driver.maxResultSize
│   │   → Maximum serialized result size collectable to driver
│   │
│   ├── spark.driver.extraClassPath
│   │   → Additional classpath entries added to driver JVM
│   │
│   ├── spark.driver.extraJavaOptions
│   │   → Additional JVM options passed to driver
│   │
│   ├── spark.driver.extraLibraryPath
│   │   → Additional native library search path for driver
│   │
│   ├── spark.driver.userClassPathFirst
│   │   → Gives user jars precedence over Spark jars
│   │
│   ├── spark.driver.bindAddress
│   │   → Network interface/address driver binds to
│   │
│   ├── spark.driver.host
│   │   → Hostname/IP advertised to executors
│   │
│   ├── spark.driver.port
│   │   → RPC communication port for driver
│   │
│   ├── spark.driver.blockManager.port
│   │   → Driver BlockManager service port
│   │
│   ├── spark.driver.supervise
│   │   → Restarts failed driver automatically in standalone mode
│   │
│   ├── spark.driver.timeout
│   │   → Driver timeout used for liveness detection
│   │
│   └── log
│       ├── spark.driver.log.localDir
│       │   → Local directory for structured driver logs
│       │
│       ├── spark.driver.log.dfsDir
│       │   → Distributed filesystem path for persisted logs
│       │
│       └── spark.driver.log.layout
│           → Structured log output layout pattern
│
└── executor
    ├── spark.executor.instances
    │   → Number of executor JVMs requested
    │
    ├── spark.executor.memory
    │   → JVM heap memory allocated per executor
    │
    ├── spark.executor.memoryOverhead
    │   → Non-heap/off-heap executor memory reservation
    │
    ├── spark.executor.memoryOverheadFactor
    │   → Factor used to calculate executor overhead memory
    │
    ├── spark.executor.pyspark.memory
    │   → Dedicated memory reserved for PySpark worker
    │
    ├── spark.executor.cores
    │   → Number of task slots per executor
    │
    ├── spark.executor.extraClassPath
    │   → Additional classpath entries added to executors
    │
    ├── spark.executor.extraJavaOptions
    │   → Additional JVM options passed to executors
    │
    ├── spark.executor.defaultJavaOptions
    │   → Default JVM options appended before user options
    │
    ├── spark.executor.extraLibraryPath
    │   → Additional native library search path for executors
    │
    ├── spark.executor.userClassPathFirst
    │   → Gives user jars precedence in executor classpath
    │
    ├── spark.executor.heartbeatInterval
    │   → Interval between executor heartbeats to driver
    │
    ├── spark.executor.id
    │   → Internal unique executor identifier
    │
    ├── spark.executor.processTreeMetrics.enabled
    │   → Enables executor process tree metric collection
    │
    ├── spark.executor.metrics.pollingInterval
    │   → Polling interval for executor metrics
    │
    ├── env
    │   └── spark.executorEnv.<NAME>
    │       → Environment variable propagated to executors
    │
    ├── logs
    │   └── rolling
    │       ├── spark.executor.logs.rolling.strategy
    │       │   → Strategy used for executor log rolling
    │       │
    │       ├── spark.executor.logs.rolling.maxRetainedFiles
    │       │   → Number of retained rolled log files
    │       │
    │       ├── spark.executor.logs.rolling.time.interval
    │       │   → Time interval between log rotations
    │       │
    │       ├── spark.executor.logs.rolling.size.maxBytes
    │       │   → Maximum log size before rotation
    │       │
    │       └── spark.executor.logs.rolling.enableCompression
    │           → Compresses rotated executor logs
    │
    └── resource
        └── <resource>
            ├── spark.executor.resource.<resource>.amount
            │   → Quantity of custom resource per executor
            │
            ├── spark.executor.resource.<resource>.discoveryScript
            │   → Script used to discover executor resources
            │
            └── spark.executor.resource.<resource>.vendor
                → Vendor identifier for resource plugin
```

## 2 — spark.resource + spark.memory + spark.dynamicAllocation

```text
spark
├── resource
│   ├── spark.resources.discoveryPlugin
│   │   → Plugin class used for cluster resource discovery
│   │
│   ├── spark.resources.warningMissingResources
│   │   → Warns when requested resources are unavailable
│   │
│   ├── driver
│   │   └── resource
│   │       └── <resource>
│   │           ├── spark.driver.resource.<resource>.amount
│   │           │   → Quantity of custom resource assigned to driver
│   │           │
│   │           ├── spark.driver.resource.<resource>.discoveryScript
│   │           │   → Script used to discover driver resources
│   │           │
│   │           └── spark.driver.resource.<resource>.vendor
│   │               → Vendor identifier for resource plugin
│   │
│   └── task
│       └── resource
│           └── <resource>
│               ├── spark.task.resource.<resource>.amount
│               │   → Quantity of custom resource required per task
│               │
│               └── spark.task.resource.<resource>.vendor
│                   → Vendor identifier for task resource
│
├── memory
│   ├── spark.memory.fraction
│   │   → Fraction of heap used for execution + storage
│   │
│   ├── spark.memory.storageFraction
│   │   → Portion of unified memory reserved for cached data
│   │
│   ├── spark.memory.debugFill
│   │   → Fills freed memory with debug patterns
│   │
│   └── offHeap
│       ├── spark.memory.offHeap.enabled
│       │   → Enables off-heap memory allocation
│       │
│       └── spark.memory.offHeap.size
│           → Total off-heap memory allocation size
│
└── dynamicAllocation
    ├── spark.dynamicAllocation.enabled
    │   → Enables automatic executor scaling
    │
    ├── spark.dynamicAllocation.minExecutors
    │   → Minimum number of executors maintained
    │
    ├── spark.dynamicAllocation.maxExecutors
    │   → Maximum number of executors allowed
    │
    ├── spark.dynamicAllocation.initialExecutors
    │   → Initial executor count at startup
    │
    ├── spark.dynamicAllocation.executorIdleTimeout
    │   → Removes idle executors after timeout
    │
    ├── spark.dynamicAllocation.cachedExecutorIdleTimeout
    │   → Idle timeout for executors holding cached blocks
    │
    ├── spark.dynamicAllocation.schedulerBacklogTimeout
    │   → Backlog duration before requesting executors
    │
    ├── spark.dynamicAllocation.sustainedSchedulerBacklogTimeout
    │   → Sustained backlog duration for further scaling
    │
    ├── spark.dynamicAllocation.executorAllocationRatio
    │   → Fraction controlling executor scaling aggressiveness
    │
    ├── spark.dynamicAllocation.testing
    │   → Internal testing mode for dynamic allocation
    │
    └── shuffleTracking
        ├── spark.dynamicAllocation.shuffleTracking.enabled
        │   → Enables shuffle tracking without external shuffle service
        │
        └── spark.dynamicAllocation.shuffleTracking.timeout
            → Timeout for retained shuffle tracking metadata
```

## 3. spark.sql
```text
spark
└── sql
    ├── spark.sql.shuffle.partitions
    │   → Default shuffle partition count for SQL operations
    │
    ├── spark.sql.autoBroadcastJoinThreshold
    │   → Maximum size eligible for broadcast joins
    │
    ├── spark.sql.broadcastTimeout
    │   → Timeout waiting for broadcast completion
    │
    ├── spark.sql.caseSensitive
    │   → Enables case-sensitive SQL analysis
    │
    ├── spark.sql.session.timeZone
    │   → Session timezone used in SQL operations
    │
    ├── spark.sql.ansi.enabled
    │   → Enables ANSI SQL compliant behavior
    │
    ├── spark.sql.storeAssignmentPolicy
    │   → Controls assignment semantics for inserts/casts
    │
    ├── spark.sql.catalogImplementation
    │   → Catalog implementation used by Spark SQL
    │
    ├── adaptive
    │   ├── spark.sql.adaptive.enabled
    │   │   → Enables Adaptive Query Execution
    │   │
    │   ├── spark.sql.adaptive.localShuffleReader.enabled
    │   │   → Enables local shuffle reader optimization
    │   │
    │   ├── spark.sql.adaptive.forceOptimizeSkewedJoin
    │   │   → Forces skew join optimization
    │   │
    │   ├── spark.sql.adaptive.advisoryPartitionSizeInBytes
    │   │   → Target partition size used by AQE
    │   │
    │   ├── coalescePartitions
    │   │   ├── spark.sql.adaptive.coalescePartitions.enabled
    │   │   │   → Enables dynamic shuffle partition coalescing
    │   │   │
    │   │   ├── spark.sql.adaptive.coalescePartitions.parallelismFirst
    │   │   │   → Prioritizes parallelism over partition sizing
    │   │   │
    │   │   ├── spark.sql.adaptive.coalescePartitions.initialPartitionNum
    │   │   │   → Initial shuffle partition count before AQE
    │   │   │
    │   │   └── spark.sql.adaptive.coalescePartitions.minPartitionSize
    │   │       → Minimum coalesced partition size
    │   │
    │   └── skewJoin
    │       ├── spark.sql.adaptive.skewJoin.enabled
    │       │   → Enables skew join optimization
    │       │
    │       ├── spark.sql.adaptive.skewJoin.skewedPartitionFactor
    │       │   → Multiplier used to detect skewed partitions
    │       │
    │       └── spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes
    │           → Absolute threshold for skewed partition detection
    │
    ├── files
    │   ├── spark.sql.files.maxPartitionBytes
    │   │   → Maximum bytes per file scan partition
    │   │
    │   ├── spark.sql.files.openCostInBytes
    │   │   → Estimated cost of opening a file
    │   │
    │   ├── spark.sql.files.ignoreCorruptFiles
    │   │   → Ignores corrupt files during scans
    │   │
    │   ├── spark.sql.files.ignoreMissingFiles
    │   │   → Ignores missing files during scans
    │   │
    │   └── spark.sql.files.maxRecordsPerFile
    │       → Maximum records written per output file
    │
    ├── parquet
    │   ├── spark.sql.parquet.compression.codec
    │   │   → Compression codec used for Parquet writes
    │   │
    │   ├── spark.sql.parquet.filterPushdown
    │   │   → Enables Parquet predicate pushdown
    │   │
    │   ├── spark.sql.parquet.mergeSchema
    │   │   → Merges Parquet schemas across files
    │   │
    │   └── spark.sql.parquet.outputTimestampType
    │       → Timestamp encoding type for Parquet writes
    │
    ├── orc
    │   ├── spark.sql.orc.compression.codec
    │   │   → Compression codec used for ORC writes
    │   │
    │   ├── spark.sql.orc.filterPushdown
    │   │   → Enables ORC predicate pushdown
    │   │
    │   └── spark.sql.orc.enableVectorizedReader
    │       → Enables vectorized ORC reader
    │
    ├── execution
    │   └── arrow
    │       ├── spark.sql.execution.arrow.pyspark.enabled
    │       │   → Enables Arrow optimization for PySpark
    │       │
    │       ├── spark.sql.execution.arrow.maxRecordsPerBatch
    │       │   → Maximum records per Arrow batch
    │       │
    │       └── spark.sql.execution.arrow.pyspark.fallback.enabled
    │           → Falls back when Arrow execution fails
    │
    ├── optimizer
    │   ├── spark.sql.optimizer.dynamicPartitionPruning.enabled
    │   │   → Enables dynamic partition pruning
    │   │
    │   └── spark.sql.optimizer.runtime.bloomFilter.enabled
    │       → Enables runtime bloom filter optimization
    │
    ├── cbo
    │   ├── spark.sql.cbo.enabled
    │   │   → Enables cost-based optimizer
    │   │
    │   └── spark.sql.cbo.joinReorder.enabled
    │       → Enables join reordering via CBO
    │
    ├── statistics
    │   └── spark.sql.statistics.histogram.enabled
    │       → Enables histogram statistics collection
    │
    ├── sources
    │   └── spark.sql.sources.partitionOverwriteMode
    │       → Controls static vs dynamic partition overwrite
    │
    └── inMemoryColumnarStorage
        ├── spark.sql.inMemoryColumnarStorage.compressed
        │   → Compresses cached columnar batches
        │
        └── spark.sql.inMemoryColumnarStorage.batchSize
            → Batch size used for cached columnar storage
```

## 4 — spark.sql.streaming
```text
spark
└── sql
    └── streaming
        ├── spark.sql.streaming.checkpointLocation
        │   → Default checkpoint location for streams
        │
        ├── spark.sql.streaming.forceDeleteTempCheckpointLocation
        │   → Deletes temporary checkpoint directories automatically
        │
        ├── spark.sql.streaming.metricsEnabled
        │   → Enables Structured Streaming metrics
        │
        ├── spark.sql.streaming.noDataMicroBatches.enabled
        │   → Executes batches even without new data
        │
        ├── spark.sql.streaming.stopTimeout
        │   → Timeout while stopping streaming queries
        │
        ├── stateStore
        │   ├── spark.sql.streaming.stateStore.providerClass
        │   │   → State store implementation class
        │   │
        │   ├── spark.sql.streaming.stateStore.minDeltasForSnapshot
        │   │   → Delta count before snapshot generation
        │   │
        │   ├── spark.sql.streaming.stateStore.maintenanceInterval
        │   │   → Interval for state store maintenance
        │   │
        │   └── rocksdb
        │       ├── spark.sql.streaming.stateStore.rocksdb.compactOnCommit
        │       │   → Compacts RocksDB state on commit
        │       │
        │       ├── spark.sql.streaming.stateStore.rocksdb.blockCacheSizeMB
        │       │   → RocksDB block cache size
        │       │
        │       ├── spark.sql.streaming.stateStore.rocksdb.lockAcquireTimeoutMs
        │       │   → Timeout acquiring RocksDB state locks
        │       │
        │       └── spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage
        │           → Enables bounded RocksDB memory usage
        │
        ├── fileSource
        │   ├── spark.sql.streaming.fileSource.cleanSource
        │   │   → Cleans processed source files
        │   │
        │   ├── spark.sql.streaming.fileSource.log.compactInterval
        │   │   → Metadata log compaction interval
        │   │
        │   └── spark.sql.streaming.fileSource.log.cleanupDelay
        │       → Delay before deleting old metadata logs
        │
        ├── kafka
        │   ├── spark.sql.streaming.kafka.useDeprecatedOffsetFetching
        │   │   → Uses legacy Kafka offset fetching
        │   │
        │   └── spark.sql.streaming.kafka.allowNonConsecutiveOffsets
        │       → Allows gaps in Kafka offsets
        │
        └── realTimeMode
            ├── spark.sql.streaming.realTimeMode.enabled
            │   → Enables Structured Streaming real-time mode
            │
            ├── spark.sql.streaming.realTimeMode.checkpointInterval
            │   → Interval between RTM checkpoints
            │
            ├── spark.sql.streaming.realTimeMode.maxContinuousTriggerDuration
            │   → Maximum RTM continuous execution duration
            │
            └── spark.sql.streaming.realTimeMode.asyncCheckpointing.enabled
                → Enables asynchronous RTM checkpointing
```

## 5 — spark.shuffle + spark.task + spark.stage
```text
spark
├── shuffle
│   ├── spark.shuffle.compress
│   │   → Compresses shuffle output blocks
│   │
│   ├── spark.shuffle.spill.compress
│   │   → Compresses spilled shuffle files
│   │
│   ├── spark.shuffle.file.buffer
│   │   → In-memory buffer size for shuffle writes
│   │
│   ├── spark.shuffle.unsafe.file.output.buffer
│   │   → Output buffer size for unsafe shuffle writer
│   │
│   ├── io
│   │   ├── spark.shuffle.io.maxRetries
│   │   │   → Maximum retries while fetching shuffle blocks
│   │   │
│   │   └── spark.shuffle.io.retryWait
│   │       → Wait duration between shuffle retries
│   │
│   ├── sort
│   │   └── spark.shuffle.sort.bypassMergeThreshold
│   │       → Threshold for bypassing merge-sort shuffle
│   │
│   ├── push
│   │   ├── spark.shuffle.push.enabled
│   │   │   → Enables push-based shuffle
│   │   │
│   │   ├── spark.shuffle.push.maxBlockSizeToPush
│   │   │   → Maximum block size eligible for push shuffle
│   │   │
│   │   └── spark.shuffle.push.reduceFileSize
│   │       → Target merged reduce file size
│   │
│   └── service
│       └── spark.shuffle.service.enabled
│           → Enables external shuffle service
│
├── reducer
│   ├── spark.reducer.maxSizeInFlight
│   │   → Maximum shuffle fetch data in flight
│   │
│   ├── spark.reducer.maxReqsInFlight
│   │   → Maximum concurrent shuffle fetch requests
│   │
│   └── spark.reducer.maxBlocksInFlightPerAddress
│       → Maximum blocks fetched concurrently per host
│
├── task
│   ├── spark.task.maxFailures
│   │   → Maximum retry attempts before task failure
│   │
│   ├── spark.task.cpus
│   │   → Number of CPUs required per task
│   │
│   ├── reaper
│   │   ├── spark.task.reaper.enabled
│   │   │   → Enables killing interrupted/stuck tasks
│   │   │
│   │   ├── spark.task.reaper.pollingInterval
│   │   │   → Polling interval for task reaper
│   │   │
│   │   └── spark.task.reaper.killTimeout
│   │       → Timeout before force-killing stuck tasks
│   │
│   └── resource
│       └── <resource>
│           └── spark.task.resource.<resource>.amount
│               → Quantity of custom resource required per task
│
└── stage
    ├── spark.stage.maxConsecutiveAttempts
    │   → Maximum retry attempts allowed per stage
    │
    └── spark.stage.ignoreDecommissionFetchFailure
        → Ignores fetch failures from decommissioned executors
```


## 6 — spark.app + spark.serializer + spark.kryo

```text
spark
├── app
│   ├── spark.app.name
│   │   → Human-readable Spark application name
│   │
│   ├── spark.app.id
│   │   → Unique runtime application identifier
│   │
│   ├── spark.app.submitTime
│   │   → Timestamp when application was submitted
│   │
│   └── spark.app.startTime
│       → Timestamp when application started execution
│
├── serializer
│   ├── spark.serializer
│   │   → Serializer implementation used by Spark
│   │
│   ├── spark.serializer.objectStreamReset
│   │   → Object stream reset interval for Java serialization
│   │
│   └── spark.serializer.extraDebugInfo
│       → Adds additional serializer debugging information
│
└── kryo
    ├── spark.kryo.registrationRequired
    │   → Requires explicit Kryo class registration
    │
    ├── spark.kryo.referenceTracking
    │   → Enables object reference tracking in Kryo
    │
    ├── spark.kryo.unsafe
    │   → Enables unsafe Kryo optimizations
    │
    ├── spark.kryo.classesToRegister
    │   → Pre-registers classes for Kryo serialization
    │
    ├── spark.kryo.registrator
    │   → Custom Kryo registrator implementation
    │
    ├── spark.kryo.userRegistrators
    │   → Additional Kryo registrator implementations
    │
    ├── spark.kryoserializer.buffer
    │   → Initial Kryo serialization buffer size
    │
    └── spark.kryoserializer.buffer.max
        → Maximum Kryo serialization buffer size
```

## 7 — spark.scheduler + spark.storage + spark.network
```text
spark
├── scheduler
│   ├── spark.scheduler.mode
│   │   → Scheduling mode (FIFO or FAIR)
│   │
│   ├── spark.scheduler.revive.interval
│   │   → Interval for reviving resource offers
│   │
│   ├── spark.scheduler.minRegisteredResourcesRatio
│   │   → Minimum resources required before scheduling starts
│   │
│   ├── spark.scheduler.maxRegisteredResourcesWaitingTime
│   │   → Maximum wait time for cluster resources
│   │
│   ├── spark.scheduler.listenerbus.eventqueue.capacity
│   │   → Capacity of scheduler listener event queue
│   │
│   ├── spark.scheduler.listenerbus.shared.capacity
│   │   → Shared listener queue capacity
│   │
│   ├── spark.scheduler.allocation.file
│   │   → FAIR scheduler allocation XML file
│   │
│   └── spark.scheduler.excludeOnFailure.enabled
│       → Enables executor exclusion after failures
│
├── storage
│   ├── spark.storage.memoryMapThreshold
│   │   → Threshold above which mmap is used for block reads
│   │
│   ├── spark.storage.cleanupFilesAfterExecutorExit
│   │   → Removes local files after executor termination
│   │
│   ├── spark.storage.decommission.enabled
│   │   → Enables storage decommissioning support
│   │
│   ├── spark.storage.decommission.shuffleBlocks.enabled
│   │   → Migrates shuffle blocks during decommissioning
│   │
│   ├── spark.storage.decommission.rddBlocks.enabled
│   │   → Migrates cached RDD blocks during decommissioning
│   │
│   ├── spark.storage.replication.proactive
│   │   → Proactively replicates cached blocks
│   │
│   └── spark.storage.replication.policy
│       → Replication policy implementation class
│
└── network
    ├── spark.network.timeout
    │   → Global network communication timeout
    │
    ├── spark.network.timeoutInterval
    │   → Interval for network timeout checks
    │
    ├── spark.network.auth.rpcTimeout
    │   → RPC authentication timeout
    │
    ├── crypto
    │   ├── spark.network.crypto.enabled
    │   │   → Enables encrypted network communication
    │   │
    │   ├── spark.network.crypto.cipher
    │   │   → Cipher algorithm used for encryption
    │   │
    │   ├── spark.network.crypto.keyLength
    │   │   → Encryption key length
    │   │
    │   ├── spark.network.crypto.keyFactoryAlgorithm
    │   │   → Key factory algorithm used for crypto
    │   │
    │   └── spark.network.crypto.saslFallback
    │       → Falls back to SASL if crypto unsupported
    │
    └── io
        ├── spark.network.io.preferDirectBufs
        │   → Prefers direct byte buffers for IO
        │
        ├── spark.network.io.connectionTimeout
        │   → Network connection establishment timeout
        │
        ├── spark.network.io.serverThreads
        │   → Number of Netty server threads
        │
        ├── spark.network.io.clientThreads
        │   → Number of Netty client threads
        │
        └── spark.network.io.backLog
            → Socket backlog size for network server
```

## 8 — spark.eventLog + spark.ui + spark.history
```text
spark
├── eventLog
│   ├── spark.eventLog.enabled
│   │   → Enables Spark event logging
│   │
│   ├── spark.eventLog.dir
│   │   → Directory where event logs are stored
│   │
│   ├── spark.eventLog.compress
│   │   → Compresses Spark event logs
│   │
│   ├── spark.eventLog.logBlockUpdates.enabled
│   │   → Logs block manager updates into event logs
│   │
│   ├── spark.eventLog.buffer.kb
│   │   → Event log write buffer size
│   │
│   ├── spark.eventLog.erasureCoding.enabled
│   │   → Enables erasure coding for event logs
│   │
│   └── spark.eventLog.longForm.enabled
│       → Stores full callsite information in logs
│
├── ui
│   ├── spark.ui.enabled
│   │   → Enables Spark Web UI
│   │
│   ├── spark.ui.port
│   │   → Port used by Spark UI
│   │
│   ├── spark.ui.reverseProxy
│   │   → Enables reverse proxy support for UI
│   │
│   ├── spark.ui.reverseProxyUrl
│   │   → External reverse proxy URL for UI
│   │
│   ├── spark.ui.retainedJobs
│   │   → Number of completed jobs retained in UI
│   │
│   ├── spark.ui.retainedStages
│   │   → Number of completed stages retained in UI
│   │
│   ├── spark.ui.retainedTasks
│   │   → Number of completed tasks retained in UI
│   │
│   ├── spark.ui.retainedExecutors
│   │   → Number of dead executors retained in UI
│   │
│   ├── spark.ui.killEnabled
│   │   → Enables killing jobs/stages from UI
│   │
│   ├── spark.ui.filters
│   │   → Servlet filters applied to Spark UI
│   │
│   ├── spark.ui.view.acls
│   │   → Users allowed to view Spark UI
│   │
│   ├── spark.ui.view.acls.groups
│   │   → Groups allowed to view Spark UI
│   │
│   ├── spark.ui.acls.enable
│   │   → Enables UI access control lists
│   │
│   └── liveUpdate
│       ├── spark.ui.liveUpdate.enabled
│       │   → Enables live UI updates
│       │
│       ├── spark.ui.liveUpdate.period
│       │   → Interval between live UI refreshes
│       │
│       └── spark.ui.liveUpdate.minFlushPeriod
│           → Minimum flush interval for UI updates
│
└── history
    ├── spark.history.provider
    │   → History provider implementation
    │
    ├── spark.history.retainedApplications
    │   → Number of applications retained in history server
    │
    ├── spark.history.custom.executor.log.url
    │   → Custom executor log URL pattern
    │
    ├── spark.history.fs.logDirectory
    │   → Event log directory monitored by history server
    │
    ├── spark.history.fs.update.interval
    │   → Poll interval for new event logs
    │
    ├── spark.history.fs.cleaner.enabled
    │   → Enables automatic history log cleanup
    │
    ├── spark.history.fs.cleaner.interval
    │   → Interval between history cleanup runs
    │
    ├── spark.history.fs.cleaner.maxAge
    │   → Maximum age before deleting old logs
    │
    ├── spark.history.fs.endEventReparseChunkSize
    │   → Chunk size used while reparsing incomplete logs
    │
    ├── spark.history.fs.inProgressOptimization.enabled
    │   → Optimizes handling of in-progress applications
    │
    ├── spark.history.ui.maxApplications
    │   → Maximum applications displayed in history UI
    │
    └── spark.history.store.maxDiskUsage
        → Maximum disk usage allowed for history store
```