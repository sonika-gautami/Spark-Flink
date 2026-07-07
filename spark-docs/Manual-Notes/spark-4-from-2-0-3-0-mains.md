```text
AQE - Adaptive Query Engine optimizations
    - improvements
    - AQE on joins.

DPP - Dynamic Partition Pruning

DSv2 - Data Source v2 APIs
    - Predicate, Aggregations PushDown
    - Column, Partition Pruning
    - Vectorized reads

SparkOperator - Kubernetes Deployments.

VARIANT - type
    - semi-structured type
    - use-case: JSON with evolving schema.

RocksDB state store

ANSI SQL mode
    - stronger type checks
    - type-cast are strict.

Trigger.AvailableNow
    With Trigger.AvailableNow:
        - each run will only process up to the “end offsets at start”, then stop.
        - Any events that arrive after the run started will be picked up only by the next run.
        - This behaves like “micro-batched incremental batch.”
        - Use AvailableNow only if you intentionally want scheduled catch-up runs (e.g., every minute/5 minutes)
          and can tolerate that “events during the run” wait until the next run.
    With Trigger.ProcessingTime("500 ms"):
        - the query keeps running and will continue consuming new events as they arrive
          (subject to processing capacity). This is the typical “streaming pipe.”
        - If you need continuous near-real-time propagation from Kafka → Kafka,
           use ProcessingTime (or similar continuous operation).

RealTimeMode : GA in 4.1.0
    - Avoids resource scheduling for every batch by adding continuous running tasks (like flink)
    - Allows low latency than traditional spark-streaming    

The Spark 4.x Evolution: Spark Connect
    - The biggest change is that the Driver and Client are now decoupled
    - Your code (the Client) no longer needs to run in the same process or even the same language as the Driver.
    - Though the client process also needs to keep running.
    - Launch Spark server with Spark Connect; We can now connect to it remotely using Spark Connect.
    - We do this by creating a remote Spark session on the client where our application runs.
          import org.apache.spark.sql.SparkSession
          val spark = SparkSession.builder
                                  .remote("sc://localhost:443/;token=ABCDEFG") // create a remote Spark session on the client
                                  .getOrCreate()



--- Monitoring & Debugging perspective ---
- native prometheus endpoint:
    - application, executor, streaming, dag-scheduler, dynamic-allocation level metrics.
- StreamingQueryListener abstract class
    - no of processed rows in batch
    - input rows, processing rows
    - batch duration
    - watermark
    - per state operator - no of rows and no of rows dropped with watermark
    - per source - endOffset
- df.observe
- df.expalain(mode = 'formatted|cost|codegen|extended')
- rolling event-log files.
- UI has new tabs
    - existign tabes, AQE specific metrics are displayed, RockDB state, spark-connect, off-heap
    - Streaming
    - JDBC/ODBC
```


------------------------------
## Core Architecture & Engine Verifications## 
1. AQE (Adaptive Query Execution)
    - AQE was strictly intended for batch processing. 
    - Starting in Spark 4.1, AQE is now fully supported for stateless streaming workloads and 
    - is turned on by default (spark.sql.adaptive.streaming.stateless.enabled = true). [3]
    - AQE on Joins: Dynamic join optimizations (like dynamically converting 
       a Sort-Merge Join into a Broadcast Hash Join if a shuffle partition size drops below the threshold) 
       now apply actively to live streaming datasets.

## 2. DPP (Dynamic Partition Pruning)
-  DPP operates side-by-side with AQE. 
- When a large fact table is joined with a filtered dimension table, 
   Spark uses runtime results from the dimension side 
   to skip reading irrelevant physical partitions of the fact table, 
   saving substantial disk and network I/O.

## 3. DSv2 (Data Source v2) APIs
- Predicate / Aggregation Pushdown: Filter criteria (WHERE) and group-by calculations are evaluated directly by the underlying engine (e.g., ClickHouse, Postgres, or Delta Parquet footers) before pulling blocks into Spark memory.
- Column / Partition Pruning: Only the exact fields and partition keys queried are pulled from disk.
- Vectorized Reads: Utilizing Apache Arrow, DSv2 streams chunked columnar record batches directly to Spark execution tasks, bypassing slow row-by-row Java object instantiation.

## 4. SparkOperator (Kubernetes)
- The cloud-native deployment model relies on the standardized, CNCF-backed Apache Spark Operator pattern. 
- It abstracts the programmatic creation of headless services, pod templates, service accounts, and localized dynamic-allocation routines natively within kubectl.

## 5. VARIANT Data Type
- Inspired by Snowflake, VARIANT stores semi-structured payloads (like JSON logs) in an optimized shredded binary format.
- Use-Case: Perfect for IoT or app tracking events where JSON schemas evolve constantly. 
- It eliminates the performance penalties of string-based parsing via functions like get_json_object. 
- Instead, you query fields using clean dot-notation paths natively, 
      yielding up to 8x faster query execution. [4, 5, 6, 7, 8, 9]

## 6. RocksDB State Store
- For heavy stateful operations (like stream-to-stream joins or windows), 
  the default HDFS-backed state store will throw Out-Of-Memory (OOM) errors if state size surpasses RAM boundaries. 
- The embedded RocksDB state store keeps the state active off-heap on worker local NVMe disks, allowing state sizes to scale cleanly into terabytes.

## 7. ANSI SQL Mode
- While ANSI SQL mode existed previously, Spark 4.0 enables ANSI SQL mode by default.
- Data type casting is highly strict. 
- Invalid conversions or operations (like a division by zero or numerical overflows) will now explicitly throw a runtime Exception instead of silently emitting a NULL value. [2, 8, 10]

## 8. Trigger.AvailableNow vs. Trigger.ProcessingTime
* Trigger.AvailableNow:  
  * It operates as an "incremental batch sync" by establishing a fixed offset roof when the job starts,
      processing that fixed work, and shutting down.
  * In Spark 4.0+, Spark will explicitly fall back to single-batch execution 
     if even one source in a multi-source query lacks native support for AvailableNow. 
    - This design prevents data loss or duplication from unstable wrappers. 
    - Furthermore, legacy Trigger.Once is heavily discouraged/deprecated in favor of AvailableNow. [3, 11, 12, 13, 14]
* Trigger.ProcessingTime: 
  * This remains the default continuous micro-batch loop engine. 
  * If specified at "500 ms", the engine regularly sweeps for any incoming logs without shutting down the query.

## 9. RealTimeMode
* The "Real-Time Mode" feature is a massive upgrade to Structured Streaming that 
   drops micro-batch overhead for continuous, sub-millisecond event processing. [15, 17]
* Introduced via Spark 4.1 community tracks,
   ensure your deployment environment explicitly sets the internal configuration flag 
   (spark.databricks.streaming.realTimeMode.enabled true) and 
   uses continuous task worker allocations to completely bypass standard driver micro-batch scheduling loops. [15, 16, 18]

## 10. Spark Connect Client-Server Architecture
- Decouples client applications from the heavy Spark Driver process. 
- The client is an ultra-lightweight process (e.g., the pure Python client requires no JVM local overhead). [8, 10, 19]
* Mechanism: Client code constructs an unresolved logical query plan, 
  * packages it via Protocol Buffers, 
  * and streams it via gRPC over HTTP/2 to the remote Spark Server. 
    * The server builds the physical execution plans and 
    * returns results back as highly efficient Apache Arrow-encoded record batches. [19, 20]
* Streaming Support: Spark 4.x extends full Spark Connect compatibility to streaming, supporting DataStreamReader, DataStreamWriter, and StreamingQueryListener routines over gRPC. [20]

------------------------------
## Verification of Monitoring & Debugging Features
* Native Prometheus Endpoint: 
  * Natively exposes engine telemetry directly to scrape targets without needing external Java agent hacks. 
  * It isolates executor, streaming.watermark, dag-scheduler, and dynamic-allocation slots.
* StreamingQueryListener: 
  * Captures operational telemetry inside micro-batches, 
  * revealing 
    * inputRowsPerSecond, 
    * processedRowsPerSecond, 
    * execution batch duration, 
    * active watermarks, and 
    * granular RocksDB drop counts due to late-arriving data.
* df.observe(): 
  * Allows injecting a pipeline callback metric block to compute custom row statistics or count checks along the streaming pipeline without forcing an expensive duplicate data action.
* df.explain(mode='formatted'):  
  * Mode attributes (formatted, cost, codegen, extended) output clear physical operator graphs. formatted isolates steps chronologically with structural detail.
* Rolling Event Logs: 
  * Prevents Spark infrastructure logs from filling up localized host disks by splitting long-running streaming application history traces across managed file limits.
* UI Updates: 
  * The modernized Spark 4.x UI exposes dedicated tabs for 
    * Spark Connect Sessions, 
    * RocksDB State Memory Footprints (detailing off-heap block cache vs. SST file counts), and 
    * deep visual graphs highlighting live AQE changes mid-execution. [3]

------------------------------

[1] [https://www.databricks.com](https://www.databricks.com/blog/introducing-apache-spark-40)
[2] [https://www.linkedin.com](https://www.linkedin.com/posts/mateizaharia_apache-spark-40-is-out-with-some-huge-improvements-activity-7333901994593599489-k9iL)
[3] [https://spark.apache.org](https://spark.apache.org/docs/latest/streaming/ss-migration-guide.html)
[4] [https://medium.com](https://medium.com/@2twitme/apache-spark-4-0s-variant-data-type-eliminates-complex-json-string-processing-1c4d89f74537)
[5] [https://www.databricks.com](https://www.databricks.com/blog/introducing-apache-spark-40)
[6] [https://medium.com](https://medium.com/@mdbilal091/apache-spark-4-0-a-complete-guide-to-whats-new-and-why-it-matters-d0817795e29f)
[7] [https://www.linkedin.com](https://www.linkedin.com/posts/prashant-kumar-pandey_why-did-spark-40-introduce-the-variant-data-activity-7384172052733345792-dAdr)
[8] [https://www.youtube.com](https://www.youtube.com/watch?v=mwyTsx1O7rM&t=9)
[9] [https://diggibyte.com](https://diggibyte.com/apache-spark-4-0/)
[10] [https://www.youtube.com](https://www.youtube.com/watch?v=WwVE_be2JuA&t=85)
[11] [https://www.linkedin.com](https://www.linkedin.com/posts/bartosz-konieczny-waitingforcode_dataengineering-apachespark-structuredstreaming-activity-7432326281133993984-7YaB)
[12] [https://spark.apache.org](https://spark.apache.org/docs/latest/api/java/org/apache/spark/sql/streaming/Trigger.html)
[13] [https://dzone.com](https://dzone.com/articles/apache-spark-3-to-apache-spark-4-migration)
[14] [https://scouts.yutori.com](https://scouts.yutori.com/eaf5731c-9569-4202-80fc-24371ebc8ac8)
[15] [https://medium.com](https://medium.com/@cralle/what-developers-need-to-know-about-apache-spark-4-1-e013ccd838f8)
[16] [https://www.reddit.com](https://www.reddit.com/r/databricks/comments/1rybc3d/realtime_mode_for_apache_spark_structured/)
[17] [https://www.databricks.com](https://www.databricks.com/blog/introducing-real-time-mode-apache-sparktm-structured-streaming)
[18] [https://github.com](https://github.com/databricks-industry-solutions/rtm-fraud-detection)
[19] [https://www.youtube.com](https://www.youtube.com/watch?v=Poz63cOyp-Q&t=116)
[20] [https://spark.apache.org](https://spark.apache.org/docs/4.0.0/spark-connect-overview.html)
[21] [https://downloads.apache.org](https://downloads.apache.org/spark/docs/4.1.0-preview4/streaming/apis-on-dataframes-and-datasets.html)
