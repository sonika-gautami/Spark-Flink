# Spark Architecture:
> Spark-Cluster: Cluster Manager + Worker Nodes

> Cluster Manager: YARN -> ResourceManager, Kubernetes Master, Mesos Master, Standalone Master

> Spark Client Code = Driver Process (JVM Process) = (client mode | cluster mode | spark-connect mode (3.5))

> KeyNotes:
> 1. tasks from different applications run in different JVMs
> 2. each driver schedules its own tasks
> 3. On same executor, across all tasks, Note that memory is shared between tasks

```text
When DynamicAllocation is disabled:

Application (1 SparkSession)  ─── executors live HERE, this whole span
   ├── Job 1   (triggered by an action, e.g. .count(), .save())
   │     ├── Stage 1.1   (bounded by a shuffle)
   │     │     └── Tasks (run on executor slots)
   │     └── Stage 1.2
   ├── Job 2
   │     └── Stage 2.1 ...
   └── Job N
   
   
With DynamicAllocation:
Application (1 SparkSession) ─── DRIVER lives HERE, the whole span (unchanged)
│                                EXECUTORS scale up/down WITHIN this span
│
│   executor pool:  [min] ──────────────────────────────────► [back to min]
│
├── Job 1   (action: .count())
│    ├── Stage 1.1  (heavy, many pending tasks)
│    │     └── backlog > schedulerBacklogTimeout
│    │           → REQUEST executors  +1 → +2 → +4 (exponential)   ▲ scale up
│    │     └── Tasks run on the new executor slots
│    └── Stage 1.2  (lighter)
│          └── some executors finish, sit idle
│                → idle > executorIdleTimeout → REMOVE them        ▼ scale down
│
├── (gap — no active job)
│    └── all non-min executors idle → removed, pool shrinks to minExecutors
│
├── Job 2   (action: .save())
│    └── Stage 2.1  (backlog again)
│          → REQUEST executors once more  +1 → +2 → …             ▲ scale up
│
└── Job N
     └── ... pool keeps breathing with demand ...

(Application ends → spark.stop() → ALL executors torn down, driver exits)



DRIVER     ████████████████████████████████████████████  ← constant, whole application
EXECUTORS  ▁▁▂▄▆█▆▄▂▁▁▁▁▂▄▆▄▂▁▁          ← elastic, tracks per-stage task backlog
           └ Job 1 ┘      └ Job 2 ┘
                ▲ bounded by minExecutors (floor) … maxExecutors (ceiling)   
```


```text
Client JVM (Driver Mode)
→ connects to Resource Manager
 → requests resources (to resource-manager)
  → Resource Manager launches Executors(JVM Processes) on Worker Nodes
   → Driver splits & sends tasks to Executors
    → Executors execute tasks (up to stage boundary on same Executor)
       (Do shuffle  + Repeat schedule + tasks)   
     → results returned to Driver
     
Client submits job 
  → Resource Manager launches Driver on a Worker Node 
    → Driver requests Executors 
      → Executors launched on Worker Nodes 
        → same execution as above

Client code (thin client, any language) 
  → gRPC connection to Spark Connect Server 
    → Server has Driver & Executors 
      → decoupled from client process             
```


```text
Detailed:


TIME →

┌─────────────────────────────────────────────────────────────────────────────┐
│ CLIENT MODE EXECUTION TIMELINE (with AQE)                                   │
└─────────────────────────────────────────────────────────────────────────────┘

T0: APPLICATION START
├─ Client JVM (Driver Process) starts
└─ User code begins execution

T1: SPARK SESSION & DAG CREATION
├─ SparkSession initialized
├─ Transformations defined (map, filter, join, etc.)
├─ Lazy evaluation: DAG built in memory (not executed yet)
└─ Action triggered (collect, write, count, etc.) → execution begins

T2: DAG COMPILATION & OPTIMIZATION
├─ Catalyst Optimizer analyzes DAG
├─ Logical Plan → Physical Plan
├─ Cost-based optimization applied
└─ Plan divided into STAGES (at shuffle boundaries)
│
└─ [AQE DECISION] Check if AQE enabled (spark.sql.adaptive.enabled = true)
   └─ If YES: Proceed with adaptive execution
   └─ If NO: Skip to T3 (static execution)

T3: RESOURCE NEGOTIATION
├─ Driver connects to Resource Manager (YARN/Kubernetes/Standalone)
├─ Driver requests: N executors, M memory, C cores each
├─ Resource Manager allocates slots on Worker Nodes
└─ Resource Manager returns executor launch commands to Driver

T4: EXECUTOR LAUNCH
├─ Driver receives executor addresses
├─ Executors (JVM processes) start on Worker Nodes
├─ Executors register with Driver
└─ Driver maintains executor state in memory

T5: STAGE 0 - TASK SCHEDULING & EXECUTION (with AQE)
│
├─ [Driver] Analyzes Stage 0
│  ├─ Input RDD has N partitions
│  ├─ Creates N tasks (one per partition)
│  └─ Determines data locality
│
├─ [AQE] Sets initial partition number based on estimates
│  ├─ If shuffle stage → uses spark.sql.shuffle.partitions (default 200)
│  └─ If no estimates available → uses estimate from previous stage
│
├─ [Driver] Sends Task Set to Executors
│  ├─ Task 0 → Executor 1
│  ├─ Task 1 → Executor 2
│  └─ Task N → Executor 3
│
├─ [Executors] Execute Tasks in Parallel
│  ├─ Executor 1: runs Task 0, generates statistics
│  ├─ Executor 2: runs Task 1, generates statistics
│  ├─ Executor 3: runs Task N, generates statistics
│  └─ All tasks run concurrently
│
├─ [AQE MONITORING] Collects Runtime Statistics
│  ├─ Output size per task/partition
│  ├─ Number of rows
│  ├─ Data distribution
│  └─ Spill information (if data > memory)
│
├─ [Driver] Waits for Stage 0 Completion
│  └─ All tasks complete
│
└─ Stage 0 Complete ✓

T6: SHUFFLE PHASE + AQE ANALYSIS
│
├─ [Driver] Receives shuffle statistics from Stage 0
├─ [Executors] Write intermediate data to shuffle files
│  └─ Data organized by target partition key
│
├─ [AQE COALESCING] Analyzes shuffle output statistics
│  ├─ Detects if partitions are too small/skewed
│  ├─ Identifies empty partitions
│  ├─ Calculates optimal partition count for Stage 1
│  └─ Example: 200 partitions → coalesce to 50 (if small output)
│
├─ [AQE DECISION TREE]
│  │
│  ├─ IF: shuffle output is small (< targetSize)
│  │  └─ ACTION: Coalesce partitions (reduce parallelism)
│  │            Example: 200 → 50 partitions
│  │
│  ├─ IF: shuffle output is skewed (some partitions >> others)
│  │  └─ ACTION: Enable Skew Join Optimization
│  │            Split large partitions into sub-partitions
│  │            Duplicate smaller side partition
│  │
│  ├─ IF: shuffle output is normal
│  │  └─ ACTION: Keep original partition count
│  │
│  └─ IF: subsequent stage is join with statistics available
│     └─ ACTION: Reorder join order based on actual sizes
│
└─ Shuffle + AQE Analysis Complete ✓

T7: STAGE 1 - TASK SCHEDULING & EXECUTION (Adapted Plan)
│
├─ [Driver] Uses ADAPTED physical plan (not original)
│  ├─ Partition count adjusted by AQE coalescing
│  ├─ Join order possibly reordered
│  ├─ Skew join flags set if needed
│  └─ Creates M tasks (M ≠ original estimate if coalesced)
│
├─ [AQE SKEW HANDLING] If skew detected
│  ├─ Task 0: processes normal-sized partition
│  ├─ Task 1: processes skewed partition (split into sub-tasks)
│  │           runs in parallel across multiple executors
│  └─ Task 2: broadcasts smaller side (if join)
│
├─ [Driver] Sends Adapted Task Set to Executors
│  ├─ Task 0 → Executor 2 (coalesced partition)
│  ├─ Task 1 → Executor 1 (skew-handled partition)
│  └─ Task 2 → Executor 3
│
├─ [Executors] Execute Stage 1 Tasks in Parallel
│  ├─ Executor 1: reads coalesced input, applies transformation
│  ├─ Executor 2: handles skew with broadcast join
│  └─ All tasks execute with actual data characteristics
│
├─ [AQE MONITORING] Collects Stage 1 Statistics
│  ├─ Output size per partition
│  ├─ Shuffle write size
│  └─ Data skewness metrics
│
└─ Stage 1 Complete ✓ (with better performance than original plan)

T8: (repeat T6-T7 for each additional stage WITH AQE REOPTIMIZATION)
│
├─ After each stage completes:
│  ├─ AQE re-analyzes all downstream stages
│  ├─ Re-estimates partition counts
│  ├─ Detects new skew patterns
│  ├─ May reorder joins again
│  └─ Submits new stage with adapted plan
│
└─ Each stage potentially re-optimized based on ACTUAL data

T9: FINAL ACTION EXECUTION
│
├─ Last stage output ready (optimized by AQE)
├─ Action (collect, write, count) executed on Driver
│  ├─ collect(): Executors send results back to Driver
│  ├─ write(): Executors write partitions to storage
│  └─ count(): Executors return counts, Driver aggregates
│
└─ Action Complete ✓

T10: CLEANUP & SHUTDOWN
├─ Driver collects final results
├─ Executors stop (if not reused)
├─ Driver process may stay alive (interactive shell) or exit
└─ Application Complete

┌─────────────────────────────────────────────────────────────────────────────┐
│ AQE KEY FEATURES & TIMING IMPACT                                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│ 1. COALESCE PARTITIONS (T6)                                                 │
│    └─ Reduces shuffle partitions if output small                            │
│    └─ Improves: Task overhead, memory pressure                              │
│    └─ Cost: Minimal (analysis only)                                         │
│                                                                             │
│ 2. SKEW JOIN OPTIMIZATION (T7)                                              │
│    └─ Splits skewed partitions into sub-partitions                          │
│    └─ Replicates smaller side for broadcast                                 │
│    └─ Improves: Join performance when data skewed                           │
│    └─ Cost: Extra network I/O for replication                               │
│                                                                             │
│ 3. DYNAMIC JOIN REORDERING (T6-T7)                                          │
│    └─ Reorders join sequence based on actual row counts                     │
│    └─ Smaller table broadcast first = less network I/O                      │
│    └─ Improves: Multi-join query performance                                │
│    └─ Cost: Analysis + potential re-planning delay                          │
│                                                                             │
│ 4. STAGE LEVEL OPTIMIZATION (T6-T7 repeated)                                │
│    └─ Each stage reoptimized based on previous stage output                 │
│    └─ No longer stuck with initial estimates                                │
│    └─ Improves: Overall execution time (10-40% typical)                     │
│    └─ Cost: Small planning overhead between stages                          │
│                                                                             │
│ 5. CONFIGURATION                                                            │
│    └─ spark.sql.adaptive.enabled = true (Spark 3.0+)                        │
│    └─ spark.sql.adaptive.coalescePartitions.enabled = true                  │
│    └─ spark.sql.adaptive.skewJoin.enabled = true                            │
│    └─ spark.sql.shuffle.partitions = 200 (initial guess)                    │
│    └─ spark.sql.adaptive.advisoryPartitionSizeInBytes = 64MB                │
│                                                                             │
│ WHEN AQE HELPS MOST:                                                        │
│    └─ Queries with unknown data distribution                                │
│    └─ Queries with join on skewed columns                                   │
│    └─ Complex multi-stage pipelines (CTEs, nested queries)                  │
│    └─ When initial partition count estimate is way off                      │
│                                                                             │
│ WHEN AQE OVERHEAD IS NOTICEABLE:                                            │
│    └─ Very fast queries (< 1 second) − analysis time overhead visible       │
│    └─ Queries with many small stages − re-planning happens frequently       │
│    └─ Network-constrained environments − broadcast replication is costly    │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```


```text
TIME →

┌─────────────────────────────────────────────────────────────────────────────┐
│ KUBERNETES OPERATOR EXECUTION TIMELINE (Spark 4.1.x with AQE)               │
│ Client Mode: Driver on local machine, Executors in K8s Pods                 │
└─────────────────────────────────────────────────────────────────────────────┘

T0: APPLICATION START (0s)
├─ Client JVM (Driver Process) starts on local machine
├─ User code begins execution
└─ spark-submit or PySpark client initializes

T1: SPARK SESSION & DAG CREATION (1-3s)
├─ SparkSession initialized
├─ Transformations defined (map, filter, join, etc.)
├─ Lazy evaluation: DAG built in memory (not executed yet)
└─ Action triggered (collect, write, count, etc.) → execution begins

T2: DAG COMPILATION & OPTIMIZATION (3-10s)
├─ Catalyst Optimizer analyzes DAG
├─ Logical Plan → Physical Plan
├─ Cost-based optimization applied
├─ Plan divided into STAGES (at shuffle boundaries)
│
└─ [AQE CHECK] Verify AQE enabled
   ├─ spark.sql.adaptive.enabled = true (default in 4.1.x)
   └─ If YES: Plan marked for adaptive execution
   └─ If NO: Skip adaptive optimizations

T3: KUBERNETES RESOURCE NEGOTIATION (10-15s)
│
├─ [Driver Process]
│  ├─ Creates SparkApplication Custom Resource (CR)
│  └─ Submits to Kubernetes API Server
│
├─ [Kubernetes API Server]
│  ├─ Validates SparkApplication spec
│  ├─ Creates CR resource
│  └─ Notifies Spark Operator about new application
│
├─ [Spark Operator Pod]
│  ├─ Watches SparkApplication CR
│  ├─ Reads resource requests:
│  │  ├─ Number of executors: N
│  │  ├─ Memory per executor: M (e.g., 4Gi)
│  │  ├─ Cores per executor: C (e.g., 2)
│  │  └─ Driver memory (only for cluster mode)
│  └─ Generates executor pod manifests
│
├─ [Kubernetes Scheduler]
│  ├─ Receives executor pod manifests
│  ├─ Applies scheduling constraints:
│  │  ├─ Node selectors
│  │  ├─ Pod affinity/anti-affinity
│  │  ├─ Resource requests/limits
│  │  └─ Taints and tolerations
│  └─ Assigns each pod to a K8s node
│
└─ Resource Negotiation Complete ✓

T4: EXECUTOR POD CREATION & STARTUP (15-40s)
│
├─ [Kubernetes kubelet on each assigned node]
│  ├─ Receives pod spec from API server
│  ├─ Creates pod sandbox (network namespace)
│  └─ Initializes container network interface (CNI)
│
├─ [Container Image Pull] (5-15s, depends on image cache)
│  ├─ IF: image cached on node
│  │   └─ Use cached image (0-2s)
│  ├─ ELSE: pull from registry
│  │   ├─ Connect to image registry (docker.io, ECR, etc.)
│  │   ├─ Download image layers (5-15s typical)
│  │   └─ Decompress and unpack layers
│  └─ Image Pull Complete
│
├─ [Container Init Containers] (1-3s)
│  ├─ Run init containers (if configured)
│  │  ├─ Download Spark jars/dependencies
│  │  ├─ Set up environment variables
│  │  └─ Validate Java installation
│  └─ Init Containers Complete
│
├─ [JVM Process Startup per Executor Pod] (2-5s per pod)
│  ├─ JVM process starts inside container
│  ├─ Loads Spark executor libraries
│  ├─ Initializes executors memory/cache
│  └─ Executor ready to receive tasks
│
├─ [Executor Registration] (1-2s per executor)
│  ├─ Executor connects to Driver over network
│  ├─ Sends heartbeat: "Executor N ready"
│  ├─ Driver maintains executor state in memory
│  └─ Executor added to active executor list
│
├─ [TOTAL POD STARTUP TIME]
│  ├─ Network delay: 1-2s
│  ├─ Image pull (if needed): 5-15s
│  ├─ Container creation: 1-2s
│  ├─ JVM startup: 2-5s
│  ├─ Init containers: 1-3s
│  └─ Total: 10-27s per executor (sequential or parallel batch)
│
└─ All Executor Pods Started ✓

T5: STAGE 0 - TASK SCHEDULING & EXECUTION (varies)
│
├─ [Driver] Analyzes Stage 0
│  ├─ Input RDD/DataFrame has N partitions
│  ├─ Creates N tasks (one per partition)
│  ├─ Determines data locality:
│  │  ├─ Preferred: executor pod with data cached
│  │  ├─ Fallback: executor on same K8s node
│  │  ├─ Last resort: any executor (network read)
│  └─ Calculates task assignments
│
├─ [AQE] Sets initial partition number for shuffles
│  ├─ Read from spark.sql.shuffle.partitions (default 200)
│  ├─ Use previous stage output estimate if available
│  └─ Mark partitions for coalescing analysis
│
├─ [Driver] Sends Task Set to Executor Pods
│  ├─ Task 0 → Executor Pod 1 (preferred locality)
│  ├─ Task 1 → Executor Pod 2
│  ├─ Task 2 → Executor Pod 1 (same pod, different core)
│  └─ Task N → Executor Pod 3
│
├─ [Executor Pods] Execute Tasks in Parallel
│  ├─ Executor Pod 1 (2 cores): runs 2 tasks concurrently
│  │  ├─ Task 0: reads partition 0 (memory/disk)
│  │  │          applies transformations (map, filter)
│  │  │          stores output in executor memory/disk
│  │  └─ Task 2: reads partition 2 in parallel
│  │
│  ├─ Executor Pod 2 (2 cores): runs 2 tasks concurrently
│  │  ├─ Task 1: reads partition 1
│  │  └─ Task N: reads partition N
│  │
│  ├─ All executor pods execute tasks concurrently
│  ├─ Data locality optimized to minimize network
│  └─ Total Parallelism: (Pod Count × Cores per Pod)
│
├─ [AQE STATISTICS COLLECTION]
│  ├─ Each executor pod collects statistics during execution:
│  │  ├─ Output size per task (in bytes)
│  │  ├─ Number of rows per task
│  │  ├─ Data distribution/skewness
│  │  ├─ Memory usage patterns
│  │  └─ Spill information (if data exceeds memory)
│  │
│  ├─ Statistics sent back to Driver asynchronously
│  └─ Driver aggregates statistics from all tasks
│
├─ [Driver] Monitors Task Progress
│  ├─ Polls executor pods for status every 200ms
│  ├─ Tracks: completed/running/failed tasks
│  ├─ Detects executor pod failures:
│  │  ├─ Lost pod → reassign tasks to other pods
│  │  ├─ Network timeout → retry (exponential backoff)
│  │  └─ OOMKilled → may request larger pods
│  │
│  ├─ Retries failed tasks on same/different executor
│  ├─ Waits for ALL tasks in Stage 0 to complete
│  └─ Stage 0 Complete with statistics ✓
│
└─ Stage 0 Complete (with AQE statistics) ✓

T6: SHUFFLE PHASE + AQE ADAPTIVE ANALYSIS (varies 10-60s+)
│
├─ [SHUFFLE WRITE PHASE]
│  ├─ Executor pods write Stage 0 output to shuffle files
│  │  ├─ Data organized by target partition key
│  │  ├─ External Shuffle Service (optional):
│  │  │   ├─ IF enabled: shuffle data written to external service
│  │  │   ├─ Survives pod termination (more reliable)
│  │  └─ Local mode: data in executor pod memory/disk
│  │
│  ├─ Shuffle write happens on executor pods
│  ├─ Each executor writes its task outputs
│  └─ Shuffle Write Complete
│
├─ [AQE COALESCING ANALYSIS] (NEW - K8s + AQE specific)
│  ├─ Driver receives statistics from Stage 0
│  ├─ Calculates shuffle output size per partition
│  ├─ Checks against targetSize threshold:
│  │  ├─ spark.sql.adaptive.advisoryPartitionSizeInBytes = 64MB
│  │
│  ├─ [DECISION TREE]
│  │  │
│  │  ├─ IF: avg partition size < 64MB
│  │  │  │  └─ Example: 200 partitions × 100KB = 20MB total
│  │  │  └─ ACTION: Coalesce to fewer partitions
│  │  │           Algorithm: merge small partitions
│  │  │           Result: 200 → 10 partitions
│  │  │
│  │  ├─ IF: partition sizes normal (64MB - 512MB)
│  │  │  └─ ACTION: Keep original partition count
│  │  │
│  │  ├─ IF: some partitions >> avg (skewed)
│  │  │  │  ├─ Example: partition 5 = 2GB, avg = 100MB
│  │  │  │  └─ ACTION: Enable Skew Join Optimization
│  │  │  │           Split large partition into sub-partitions
│  │  │  │           Replicate smaller side for broadcast
│  │  │  │
│  │  └─ IF: next stage is join with statistics available
│  │     └─ ACTION: Reorder join order
│  │              Bring smaller table first
│  │              Optimize broadcast side
│
├─ [KUBERNETES OPERATOR + DYNAMIC ALLOCATION] (NEW - K8s specific)
│  ├─ Operator receives new partition count from AQE
│  │  ├─ Original: 200 partitions → 200 executor pods
│  │  ├─ After coalescing: 10 partitions → need only 10 pods
│  │
│  ├─ Operator scales down executor pods
│  │  ├─ Identify excess executor pods (pods 11-200)
│  │  ├─ Send SIGTERM signal to excess pods
│  │  ├─ Graceful shutdown period: 30-60 seconds
│  │  │  ├─ Pods drain active connections
│  │  │  ├─ Finish in-flight tasks (if configured)
│  │  │  └─ Close network connections
│  │  │
│  │  ├─ Pods moved to Terminating state
│  │  ├─ Kubelet forcefully kills pod after grace period
│  │  └─ Pod resources released back to cluster
│  │
│  ├─ [POTENTIAL ISSUE]
│  │  ├─ If external shuffle service NOT enabled:
│  │  │   └─ Shuffle data in terminated pods is lost!
│  │  │   └─ Stage 1 must re-fetch from remote executors
│  │  │   └─ Network bottleneck in Stage 1
│  │  │
│  │  └─ Solution: Enable external shuffle service
│  │      └─ spark.shuffle.service.enabled = true
│  │      └─ Shuffle data survives pod termination
│  │
│  └─ Executor scaling complete
│
├─ [SHUFFLE FETCH PHASE]
│  ├─ Next stage executors fetch shuffled data
│  │  ├─ Request shuffle blocks from Stage 0 executors
│  │  ├─ Network I/O: reads shuffled data over pod network
│  │  ├─ Pod overlay network (CNI): potential latency
│  │  │   ├─ Calico, Flannel, Weave, etc.
│  │  │   └─ Cross-node traffic slower than bare metal
│  │  │
│  │  ├─ Data sorted/grouped by partition key
│  │  └─ Ready for Stage 1 processing
│
└─ Shuffle Phase + AQE Analysis Complete ✓

T7: STAGE 1 - TASK SCHEDULING & EXECUTION (Adapted Plan)
│
├─ [Driver] Receives ADAPTED physical plan from AQE
│  ├─ Partition count from AQE: 10 (not original 200)
│  ├─ Join order possibly reordered (if applicable)
│  ├─ Skew join flags set (if skew detected)
│  └─ Plan markedly different from original estimate
│
├─ [AQE SKEW HANDLING] (if skew detected in Stage 0)
│  ├─ Identify skewed partitions (e.g., partition 5 = 2GB)
│  ├─ Split large partition into multiple sub-partitions
│  │  ├─ Partition 5 split → 5a (1GB), 5b (1GB)
│  │  └─ Sub-partitions processable in parallel
│  │
│  ├─ Broadcast smaller side table (join optimization)
│  │  ├─ Driver identifies smaller table
│  │  ├─ Replicates to all executor pods
│  │  └─ Reduces shuffle I/O for join
│
├─ [Driver] Calculates Task Set for Stage 1
│  ├─ Using adapted plan (10 partitions instead of 200)
│  ├─ Creates 10 tasks (one per coalesced partition)
│  ├─ Determines locality:
│  │  ├─ Prefers executors with Stage 0 shuffle data
│  │  └─ Balances across remaining executor pods
│
├─ [POTENTIAL ISSUE - K8s Dynamic Scaling]
│  ├─ Executor pods scaled down (200 → 10 pods)
│  ├─ Remaining 10 executor pods might be overloaded
│  │  ├─ Each pod now handles: 10 tasks (from 2 tasks before)
│  │  ├─ Memory pressure increases (spill to disk)
│  │  ├─ Task latency increases
│  │  └─ CPU contention within pod
│  │
│  └─ Trade-off: Cost savings vs. performance degradation
│      └─ Solution: Tune spark.dynamicAllocation.minExecutors
│      └─ Keep minimum executors to prevent bottleneck
│
├─ [Driver] Sends Adapted Task Set to Remaining Executor Pods
│  ├─ Task 0 → Executor Pod 1 (has Stage 0 shuffle data)
│  ├─ Task 1 → Executor Pod 2
│  ├─ Task 2 → Executor Pod 1 (second task on same pod)
│  └─ Task 9 → Executor Pod 10
│
├─ [Executor Pods] Execute Stage 1 Tasks in Parallel
│  ├─ Executor Pod 1 (2 cores): runs 2 tasks
│  │  ├─ Task 0: reads coalesced shuffle input
│  │  │          applies join/aggregation
│  │  │          outputs result
│  │  └─ Task 2: same pattern
│  │
│  ├─ Executor Pod 2-10: similar pattern
│  ├─ All tasks execute with ACTUAL data characteristics
│  ├─ Join operations use optimized broadcast plan
│  ├─ Skew handling parallelizes large partitions
│  └─ Overall execution faster than static plan (even with fewer pods)
│
├─ [AQE MONITORING] Collects Stage 1 Statistics
│  ├─ Output size per task
│  ├─ Shuffle write size (if next stage exists)
│  ├─ Join selectivity metrics
│  ├─ Data skewness metrics
│  └─ Memory/spill information
│
└─ Stage 1 Complete

```


```text
Streaming Application (1 SparkSession, one running query)
│   EXECUTORS requested at query start, live for the WHOLE query span
│   (they hold the state store partitions, reused batch to batch)
│
├── micro-batch 0   (a small job: stages + tasks run on existing executors)
├── micro-batch 1   (same executors, state carried forward)
├── micro-batch 2   (same executors)
│        ...
└── micro-batch N   ... forever, until query stops

(query.stop() / app exits → executors torn down)


Micro-batch mode:
  Executors: ████████████████████  whole app
  Tasks:     ▌ ▌ ▌ ▌ ▌ ▌ ▌ ▌ ▌      restart every trigger (the latency cost)

Real-time mode:
  Executors: ████████████████████  whole app
  Tasks:     ████████████████████  long-lived, all stages running concurrently
                                    (record-by-record via streaming shuffle)

- executors were already long-lived in micro-batch mode;
- real-time mode:
    - additionally makes long-lived is the tasks (per-batch task scheduling is removed)
        - Executing long-running batches (default five minutes), in which the system processes data as it becomes available
    - schedule stages concurrently,
        - this requires the number of available task slots to be equal to or greater than the number of tasks of all the stages in a batch. 
    - with data passing between tasks in memory using a streaming shuffle.
        - Passing data between stages as soon as it is produced 
                                    
```


# Metrics
Spark exposes a lot of metrics.
- available on UI,
- via API
- enable metrics - metrics.conf

## Executor Task Metrics:
- Task Metrics collected by Spark executors with the granularity of task execution.
- The metrics can be used for performance troubleshooting and workload characterization.

### Metrics:
- executorRunTime, executorCpuTime, executorDeserializeTime, executorDeserializeCpuTime
- resultSize
- jvmGCTime, ConcurrentGCCount, ConcurrentGCTime
- peakExecutionMemory
- inputMetrics. - bytesRead, recordsRead
- outputMetrics. -  bytesWritten, recordsWritten
- shuffleReadMetrics. -
- shuffleWriteMetrics. -


## Executor Metrics:
- Executor-level metrics are sent from each executor to the driver as part of the Heartbeat
  to describe the performance metrics of Executor itself like
    - JVM heap memory, OffHeap, GC information,
    - Tasks, Disks,
    - totalDuration, maxMemory
    - shuffleRead/Write

# Hardware
### Disk 
- While Spark can perform a lot of its computation in memory, it still uses local disks 
  - to store data that doesn’t fit in RAM, as well as 
  - to preserve intermediate output between stages.
- We recommend having **4-8 disks per node, configured without RAID**
- spark.local.dir variable - comma-separated list of the local disks

### Memory
- Spark can run well with anywhere from **8 GiB to hundreds of gigabytes** of memory per machine
- we recommend allocating only **at most 75% of the memory for Spark**; 
  - leave the rest for the operating system and buffer cache.
- Spark UI > Storage Tab
  - To determine how much your application uses for a certain dataset size, load part of your dataset in a Spark RDD
- Java VM does not always behave well with more than 200 GiB of RAM.
  - keep one executor **upto 200 GiB of RAM**
  - If node has more than launch more than one executor on it

### CPU Cores
- Spark scales well to tens of CPU cores per machine
- You should likely provision **at least 8-16 cores per machine**.
  - you may need more based on workload

### Network
- **Using a 10 Gigabit or higher network** is the best way to make these applications faster.
- Spark UI 
  - check how much data Spark shuffles across the network for the App.

### Others
- In general, we recommend **2- 3 tasks** per **CPU core** in your cluster.
- You can safely increase the **level of parallelism** to **more than the number of cores** in your clusters.
    - As Spark can efficiently support tasks as short as 200 ms 
      - it reuses one executor JVM across many tasks 
      - it has a low task launching cost 

# Tuning

## Serializer
- **First thing you should tune to optimize**
  - Formats that are slow to serialize objects into, or consume a large number of bytes, will greatly slow down the computation
- use **KaryoSerializer** as it's faster and compact
- used for shuffling data between worker nodes and when serializing RDDs to disk.
- spark internally uses this format for internals.
  - For App, it mmst be set
  - _"spark.serializer", "org.apache.spark.serializer.KryoSerializer"_
- consider to update the config if required, _spark.kryoserializer.buffer_
  - This value needs to be large enough to hold the largest object you will serialize.
- Finally, **if you don’t register your custom classes**, 
  - Kryo will **still work**, 
  - but it will have to store the full class name with each object, which is wasteful.

> First thing - Serialize with Kryo

## Memory 
- 3 considerations:
  - the amount of memory used by your objects (you may want **your entire dataset to fit in memory**), 
  - the cost of accessing those objects, and 
  - the overhead of garbage collection (if you have high turnover in terms of objects).

### The data-structure problem
- By default, Java objects are fast to access, 
  -  but may consume **a factor of 2-5x more space** than the “raw” data inside their fields. 
        - Java object has an “object header”, which is about **16 bytes**
        - Java Strings have about **40 bytes** of overhead over the raw string data 
          - (since they store it in an array of Chars and keep extra data such as the length),
          - each character as two bytes (unicode-16)
        - collection classes, such as HashMap and LinkedList, 
          - use linked data structures, where there is a 
            - “wrapper” object for each entry (e.g. Map.Entry). 
            - a header + pointers (typically 8 bytes each) to the next object in the list.
        - primitive types as “boxed” objects

#### The Remedies for it
- Avoid the Java features that add overhead; 
  - i.e pointer-based data structures and wrapper objects
- Use Arrays & Primitive Types
- Use Collections from -> **fastutil library**
- Avoid nested structures (small objects / pointers)
- Numeric Ids OR Enum instead String for Keys.
- If **RAM <  32 GiB of RAM**, use JVM flag **-XX:+UseCompressedOops** 
  (to make pointers be four bytes instead of eight).

> use arrays, primitive types, fastutil library collections

### Memory Management 
- **Execution Memory**
  - used for computation in shuffles, joins, sorts and aggregations
- **Storage Memory**
  - used for caching and propagating internal data across the cluster.

- **execution + storage memory = unified region (M)** 
  - M = (spark.memory.fraction, default = 0.6, 0.6 * JVM Heap-Space)
  - if one is not utilized, other can utilize it.
   - Execution may evict storage **until a threshold - R** 
     - R = (spark.memory.storageFraction, default = 0.5 = 0.5 * M)
   - Storage **can not** evict Execution
   - within M -> there is R (dedicated for Storage)

#### Determining
- Step-1: create RDD, put under Cache
- Step-2: check UI > Storage Tab
- OR
- A particular object = space for broadcast variable -> SizeEstimator’s estimate method.

### Serialized RDD Storage
- objects > too large > simpler way to reduce memory usage > store in serialized form
- RDD persistence -> **MEMORY_ONLY_SER**. 
- Spark will then store **each RDD partition as one large byte array**.
  - Cons:
    - slower access times, due to having to deserialize each object on the fly
  - Use Karyo for Serialization.

### Garbage Collection Tuning
- The cost of GC is directly proportional to no of objects.
  - so, data-structures with few objets = less GC to do
  - Also, if data is **serialized** -> then there is only **one ByteArray object for GC**.

> GC (is a problem) -> persist with serialized format

- The first step in GC tuning is to collect statistics 
  - on how frequently garbage collection occurs and 
  - the amount of time spent GC
  - To enable: `-verbose:gc -XX:+PrintGCDetails -XX:+PrintGCTimeStamps`
    - It prints in the worker’s logs each time a garbage collection occurs.

#### Advanced GC Tuning
- Java Heap Space -> two regions: 
    - Young generation
      - short-lived objects
    - Old generation
      - long-lived objects
- Young generation -> three regions
  - Eden
  - Survivor-1
  - Survivor-2
- ```text
  Eden is full -> 
    a minor GC is run on Eden -> 
      objects alive from Eden and Survivor1 ->
                            copied to Survivor2 -> 
                               The Survivor regions are swapped. 
  
  If an object is old enough or 
              Survivor2 is full, ->  
                          it is moved to Old. 
  
  Finally, when Old is close to full, -> 
                          a full GC is invoked.
  ```

- In spark, GC should ensure that:
  - long-lived RDDs -> Old generation and that 
  - the Young generation -> sufficiently sized to store short-lived objects

### when to tune what
- **Too many garbage collections** by collecting GC stats. 
  - If a **full GC is invoked multiple times before a task completes**, 
    - it means that there isn’t **enough memory available for executing tasks**.

- If there are **too many minor GC** but not many major GCs, 
  - **allocating more memory for Eden** would help. 
    - If the size of Eden is determined to be E, then 
      - you can set the size of the Young generation using the option 
      - `-Xmn=4/3*E`. (The scaling up by 4/3 is to account for space used by survivor regions as well.)

- if the **OldGen is close to being full**, 
  - reduce the amount of memory used for caching by lowering spark.memory.fraction; 
  - it is **better to cache fewer objects** than **to slow down task execution**. 
  - [Alternatively, 
    - consider decreasing the size of the Young generation. 
      - This means lowering -Xmn if you’ve set it as above. 
  - If not, try changing the value of the JVM’s NewRatio parameter. 
  - Many JVMs default this to 2, meaning that the Old generation occupies 2/3 of the heap. 
  - It should be large enough such that this fraction exceeds spark.memory.fraction.]

- Since 4.0.0, Spark uses **JDK 17 by default**, => **G1GC garbage collector the default**. 
  - with large executor heap sizes -> increase the G1 region size with `-XX:G1HeapRegionSize`.
  - As an example, 
    - Take the size of the data block read from HDFS (i.e 128 MiB). 
    - size of a decompressed block is often 2 or 3 times 
    - For 3 or 4 tasks’ worth of working space, 
    - **size of Eden** to be 4 (tasks) * 3 (decompressed) * 128MiB (hdfs block read size).

##### Setting up JVM Params    
```text
spark.executor.defaultJavaOptions or
spark.executor.extraJavaOptions
```

## Level of Parallelism
- Clusters **will not be fully utilized** unless you **set the level of parallelism for each operation high enough**.
- spark does it automatically; but you can also pass it.
- `spark.default.parallelism`

## Parallel Listing on Input Paths
- job input has large number of directories -> **increase directory listing parallelism**,
  - otherwise the process could take a very long time, 
  - especially object store like **S3**. 
- For Spark SQL with file-based data sources, you can tune 
  - `spark.sql.sources.parallelPartitionDiscovery.threshold` and 
  - `spark.sql.sources.parallelPartitionDiscovery.parallelism`
    - to improve listing parallelism.

## Memory Usage of Reduce Tasks
- OutOfMemoryError: 
  - your RDDs don’t fit in memory 
  - the working set of one of your tasks is too large. 
- Spark’s shuffle operations (sortByKey, groupByKey, reduceByKey, join, etc) 
  - build a hash table within each task (to perform the grouping), 
    - **which can often be large.**
- The simplest fix here is to **increase the level of parallelism**, 
  - so that each task’s input set is smaller. 


## Broadcasting Large Variables
- Broadcast Variable 
  - reduce the size of each serialized task 
  - reduce the cost of launching a job over a cluster. 
- If your tasks use any **large object from the driver program** (e.g. a static lookup table), 
  - consider turning it into a **broadcast** variable. 
- Spark prints th**e serialized size of each task on the master**. 
> in general, tasks larger than about 20 KiB are probably worth optimizing.


## Data Locality
- If data and the code that operates on it are together, 
  - then computation tends to be fast. 
- But if **code and data** are separated, **one must move to the other**. 
- Typically, code size is much smaller than data.
  - so, it is faster to ship serialized code than a chunk of data  
- **Spark builds its scheduling around this general principle of data**

- Data locality is how close data is to the code processing it

**In order from closest to farthest:**
- **PROCESS_LOCAL** data is in the same JVM as the running code. 
- **NODE_LOCAL** data is on the same node. 
- **NO_PREF** data is accessed equally quickly from anywhere and has no locality preference. 
- **RACK_LOCAL** data is on the same rack of servers. 
- **ANY** data is elsewhere on the network and not in the same rack.


- Spark prefers to schedule all tasks at the best locality level.
  - a) wait upto timeout expires until a busy CPU frees up to start a task on data on the same server, or 
  - b) immediately start a new task in a farther away place that requires moving data there.

