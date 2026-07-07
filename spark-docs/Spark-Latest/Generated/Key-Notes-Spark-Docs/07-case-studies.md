# 07 — What Spark's Own Docs Say About Scale

> Per the single-source policy, this file uses *only* `https://spark.apache.org/docs/latest/`. Apache Spark's documentation does **not** publish industry case studies, benchmark numbers, or named customer success stories — so this file is short and focused on the operational guidance the docs *do* provide for large clusters.

<div style="background-color: #FFFDE7; border-left: 6px solid #FDD835; padding: 15px; margin: 10px 0; border-radius: 4px; color: #5D4037;">
  <strong style="color: #F57F17;">⚠️ IMPORTANT NOTE — scope under the single-source policy</strong><br>
  <ul>
    <li>"Uber RSS / Zeus": <b>NOT covered by spark.apache.org/docs/latest</b>. The Spark docs reference "Remote Shuffle Service" only via the <code>spark.shuffle.sort.io.plugin.class</code> hook (configuration.html) and via the "Push-based shuffle overview" section. Uber's specific service, its 10,000-node scale numbers, and its 99.99% reliability claims are from the Uber Engineering Blog (a third-party source), so they are <b>not in this pack</b>.</li>
    <li>"Databricks AQE TPC-DS speedup": <b>NOT covered by spark.apache.org/docs/latest</b>. The official docs describe AQE qualitatively only.</li>
    <li>"LinkedIn Magnet" / "Facebook Cosco": <b>NOT covered</b>. These are vendor papers, not Spark docs.</li>
  </ul>
  If you need named industry case studies for interview prep, source them separately. This pack stays inside the Spark 4.1.1 docs.
</div>

## What Spark's own docs say about cluster scale

### Hardware recommendations the docs give

From **hardware-provisioning.html** (verbatim, the entire substantive content):

> "Because most Spark jobs will likely have to read input data from an external storage system (e.g. the Hadoop File System, or HBase), it is important to place it **as close to this system as possible**."

> "We recommend having **4-8 disks** per node, configured *without* RAID (just as separate mount points). In Linux, mount the disks with the `noatime` option to reduce unnecessary writes. In Spark, configure the `spark.local.dir` variable to be a comma-separated list of the local disks. If you are running HDFS, it's fine to use the same disks as HDFS."

> "In general, Spark can run well with anywhere from **8 GiB to hundreds of gigabytes** of memory per machine. In all cases, we recommend allocating only at most 75% of the memory for Spark; leave the rest for the operating system and buffer cache."

> "Finally, note that the Java VM does not always behave well with more than **200 GiB** of RAM. If you purchase machines with more RAM than this, you can launch multiple executors in a single node. In Spark's standalone mode, a worker is responsible for launching multiple executors according to its available memory and cores, and each executor will be launched in a separate Java VM."

> "In our experience, when the data is in memory, a lot of Spark applications are network-bound. Using a **10 Gigabit** or higher network is the best way to make these applications faster. This is especially true for 'distributed reduce' applications such as group-bys, reduce-bys, and SQL joins."

> "Spark scales well to tens of CPU cores per machine because it performs minimal sharing between threads. You should likely provision at least **8-16 cores** per machine. Depending on the CPU cost of your workload, you may also need more: once data is in memory, most applications are either CPU- or network-bound."

That is the full operational/scale guidance Spark publishes. There are no industry numbers, no PB/day benchmarks, no node-count claims.

## What Spark's own docs say about shuffle at scale

From **configuration.html** ("Shuffle Behavior"):

The shuffle service is what scales shuffle across executor lifecycles:

> `spark.shuffle.service.enabled` default: **false**. "Enables the external shuffle service. This service preserves the shuffle files written by executors e.g. so that executors can be safely removed, or so that shuffle fetches can continue in the event of executor failure. The external shuffle service must be set up in order to enable it."

> `spark.shuffle.service.removeShuffle` default: **true** (since 3.3). "Whether to use the ExternalShuffleService for deleting shuffle blocks for deallocated executors when the shuffle is no longer needed. Without this enabled, shuffle data on executors that are deallocated will remain on disk until the application ends."

For very large shuffles, Spark documents these scaling knobs:

> `spark.reducer.maxReqsInFlight` default: `Int.MaxValue`. "This configuration limits the number of remote requests to fetch blocks at any given point. **When the number of hosts in the cluster increase, it might lead to very large number of inbound connections to one or more nodes, causing the workers to fail under load.** By allowing it to limit the number of fetch requests, this scenario can be mitigated."

> `spark.reducer.maxBlocksInFlightPerAddress` default: `Int.MaxValue`. "This configuration limits the number of remote blocks being fetched per reduce task from a given host port. **When a large number of blocks are being requested from a given address in a single fetch or simultaneously, this could crash the serving executor or Node Manager.** This is especially useful to reduce the load on the Node Manager when external shuffle is enabled. You can mitigate this issue by setting it to a lower value."

> `spark.shuffle.io.backLog` default: **-1** (Netty default). "Length of the accept queue for the shuffle service. **For large applications, this value may need to be increased, so that incoming connections are not dropped if the service cannot keep up with a large number of connections arriving in a short period of time.** This needs to be configured wherever the shuffle service itself is running, which may be outside of the application."

> `spark.network.maxRemoteBlockSizeFetchToMem` default: `200m`. "Remote block will be fetched to disk when size of the block is above this threshold in bytes. **This is to avoid a giant request takes too much memory.** Note this configuration will affect both shuffle fetch and block manager remote block fetch. For users who enabled external shuffle service, this feature can only work when external shuffle service is at least 2.3.0."

## What Spark's own docs say about decommissioning (graceful executor removal)

From **configuration.html** ("Application Properties"):

> `spark.decommission.enabled` default: **false**. "When decommission enabled, Spark will try its best to shut down the executor gracefully. Spark will try to migrate all the RDD blocks (controlled by `spark.storage.decommission.rddBlocks.enabled`) and shuffle blocks (controlled by `spark.storage.decommission.shuffleBlocks.enabled`) from the decommissioning executor to a remote executor when `spark.storage.decommission.enabled` is enabled. With decommission enabled, Spark will also decommission an executor instead of killing when `spark.dynamicAllocation.enabled` enabled."

> `spark.storage.decommission.shuffleBlocks.enabled` default: **true**. "Whether to transfer shuffle blocks during block manager decommissioning. Requires a migratable shuffle resolver (like sort based shuffle)."

> `spark.storage.decommission.shuffleBlocks.maxThreads` default: **8**. "Maximum number of threads to use in migrating shuffle files."

> `spark.storage.decommission.fallbackStorage.path` default: `(none)`. "The location for fallback storage during block manager decommissioning. For example, `s3a://spark-storage/`. In case of empty, fallback storage is disabled. The storage should be managed by TTL because Spark will not clean it up."

This is what real production clusters use when scaling executors up and down on cloud spot/preemptible nodes — it's the supported, documented alternative to a third-party remote shuffle service.

## What Spark's own docs say about JVM scale

From **hardware-provisioning.html**:

> "Finally, note that the Java VM does not always behave well with more than 200 GiB of RAM. If you purchase machines with more RAM than this, you can launch multiple executors in a single node."

From **tuning.html**:

> "Since 4.0.0, Spark uses JDK 17 by default, which also makes the G1GC garbage collector the default. Note that with large executor heap sizes, it may be important to increase the G1 region size with `-XX:G1HeapRegionSize`."

## What Spark's own docs say about Spark Connect (decoupling driver from cluster)

From **configuration.html** ("Spark Connect — Server Configuration"):

> `spark.api.mode` default: `classic`. "For Spark Classic applications, specify whether to automatically use Spark Connect by running a local Spark Connect server. The value can be `classic` or `connect`." (since 4.0)

> `spark.connect.grpc.binding.port` default: `15002`.

> `spark.connect.grpc.maxInboundMessageSize` default: `134217728`. "Sets the maximum inbound message size for the gRPC requests. Requests with a larger payload will fail."

Spark Connect is Spark's own answer to "I want my driver to be lightweight / decoupled from the cluster". It's documented in `configuration.html`.

## Stage-Level Scheduling (heterogeneous workloads)

From **configuration.html** (table of contents):

> "Stage Level Scheduling Overview"

<div style="background-color: #E3F2FD; border-left: 6px solid #1E88E5; padding: 15px; margin: 10px 0; border-radius: 4px; color: #0D47A1;">
  <strong style="color: #1565C0;">ℹ️ NOTE</strong><br>
  Stage-Level Scheduling is referenced in <code>configuration.html</code>'s table of contents but the full body of that section was not in the snippets I retrieved. If your interview goes deep on heterogeneous workloads (ML stages needing GPUs vs ETL stages needing only CPU), refer directly to <a href="https://spark.apache.org/docs/latest/configuration.html#stage-level-scheduling-overview">configuration.html#stage-level-scheduling-overview</a>.
</div>

## References

All from `https://spark.apache.org/docs/latest/`:

- `hardware-provisioning.html` — every operational scale recommendation
- `configuration.html` — shuffle scaling knobs (`maxReqsInFlight`, `maxBlocksInFlightPerAddress`, `backLog`, `maxRemoteBlockSizeFetchToMem`); decommission settings; Spark Connect
- `tuning.html` — JDK 17 + G1 default, G1 region size note
