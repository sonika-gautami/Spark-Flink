# Spark `bucketBy` — why and when to use it

## What `bucketBy` does

`bucketBy` is used when you **write** a DataFrame or table (often with `.saveAsTable()` or `.write.bucketBy(...)`) into a fixed number of **named buckets**. Spark hashes one or more **bucket columns** and assigns each row to bucket `hash(col) % numBuckets`. Files are laid out under `bucket_id` directories (or an equivalent layout, depending on format and Spark version).

So it is **persistent physical clustering** by hash of chosen columns—not just a shuffle partition count for a single job.

## Why use it

1. **Cheaper joins later**  
   If two large tables are bucketed on the **same columns** with the **same number of buckets**, Spark can perform a **bucket-aware join**: each bucket lines up between tables, often avoiding a full shuffle or reducing it sharply.

2. **Cheaper aggregations / filters that align with buckets**  
   Work that groups or filters heavily on the bucket key can read less irrelevant data if pruning and layout help (exact benefit depends on format, statistics, and the query).

3. **Predictable file layout**  
   You get a controlled number of buckets instead of relying only on Spark’s dynamic partition sizing, which matters for metastore tables and operational tuning.

4. **Works with metastore-managed tables**  
   Common pattern: bucketed Hive or Spark SQL tables for a stable physical design.

## How matching `bucketBy` lets Spark skip the join shuffle

This is the core property: **bucketing is a contract between physical files and the catalog**. For each row, Spark places it in bucket `b` using the same rule on write for both tables:

\[
b = \text{positive\_remainder}(\text{hash}(\text{bucket\_columns}), N)
\]

where \(N\) is `numBuckets` and the hash follows Spark’s bucketing convention (typically MurmurHash3-based hashing of the clustered columns, modulo \(N\)).

**Why the join does not need a shuffle on that key**

1. **Matching keys land in matching bucket IDs** — For an equi-join on column \(K\), suppose both tables are bucketed **on \(K\)** with the **same** \(N\) and compatible types. For any concrete key value \(k\), every row in table A with `K = k` lives in bucket `hash(k) % N`, and every row in table B with `K = k` lives in the **same** bucket index. There is no pair \((a, b)\) that can join with `a.K = b.K` but sits in different bucket indices.

2. **Tasks join bucket *i* with bucket *i* only** — The engine can schedule one task per bucket index (conceptually): read only the files for bucket `i` from the left relation and bucket `i` from the right, and compute the partial join locally. Rows never need to be redistributed across the cluster **for that join key**, because potential matches were co-located at write time.

3. **`sortBy` pairs with sort-merge** — Without ordering within buckets, Spark may still scan both sides per bucket efficiently, but adding `sortBy` on the same column(s) means each bucket’s data is locally sorted on the join key, which aligns well with **sort-merge join** per bucket pair (fewer in-memory spills and clearer merge behavior than a naive hash probe in some setups).

So the avoided cost is normally the **`Exchange`/shuffle** repartitioning both inputs on the join key. You still pay for **reading** both datasets, **merging/hashing within each bucket**, and skew or uneven file sizes inside a bucket.

**When you still see a shuffle or a different join**

- Join on **different** columns than the bucket columns, or **extra** non-bucketed join predicates that change partitioning needs.
- **Bucket counts or columns do not match** between the two tables, or the catalog **does not report** bucketing (so the optimizer cannot prove alignment).
- **Broadcast hash join** is chosen because the small side is below `spark.sql.autoBroadcastJoinThreshold`.
- **AQE** or other rewrites change the plan; **skew** or **subquery** patterns can force exchanges.
- **Outer / full** joins and some complex plans may still include shuffles for correctness or implementation reasons—check `EXPLAIN` / `EXPLAIN EXTENDED` for your Spark version.

Use `EXPLAIN COST` or the SQL tab in the UI to confirm whether the plan still contains an `Exchange` on the join keys.

## When to use it

- **Large, stable fact tables** that are **joined repeatedly** on the same key(s)—for example `user_id`, `order_id`.
- **Star-schema–style joins** where the **join key is known upfront** and both sides can be (re)written with a matching `bucketBy` specification.
- When you want **repeatable physical clustering** for **maintenance and performance** of recurring batch jobs, not only a one-off `repartition` in memory.

**Matching specification matters:** same bucket column(s), same `numBuckets`, and compatible types—otherwise you do not get the join optimization.

## When to skip it or be careful

- **Small or narrow tables** — bucketing overhead and complexity often are not worth it; broadcast or a normal shuffle join may be sufficient.
- **Join keys change often** — if every new query uses different keys, pre-bucketing does not help.
- **Skewed bucket keys** — hashing does not fix hot keys; some buckets stay large while others stay small.
- **Streaming or frequent small appends** — layout and small-file problems can appear unless you consolidate (compaction or rewrite) on a schedule.
- **Changing `numBuckets` later** generally means **rewriting** the table to keep bucket alignment.

## Mental model

- **`repartition(n, col)`** — logical shuffle partitioning for **that job’s** execution; typically not persisted as table layout.
- **`bucketBy`** — declares **persisted physical buckets** keyed by columns, aimed at **future** scans and **aligned** joins.

If you describe your workload (join pattern, table sizes, Spark version, Delta versus Hive parquet), you can sanity-check whether bucketing is likely to outperform a shuffle join or sort-merge in that situation.

## Examples

The goal in these snippets is identical physical bucketing on both sides—**same bucket column(s)**, **`numBuckets`**, compatible types—so later joins on that key can use a bucket-aware execution path where applicable.

### PySpark — write two bucketed tables, then join

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.enableHiveSupport().getOrCreate()

users = spark.createDataFrame(
    [(1, "ada"), (2, "bob")],
    ["user_id", "name"],
)
orders = spark.createDataFrame(
    [(100, 1, 10.0), (101, 2, 20.5)],
    ["order_id", "user_id", "amount"],
)

NUM_BUCKETS = 64

# Persist users: one bucket per hash bucket of user_id
users.write.bucketBy(NUM_BUCKETS, "user_id").sortBy("user_id").mode(
    "overwrite"
).saveAsTable("demo.users_bucketed")

# Persist orders on the SAME key and bucket count as the dimension you join to
orders.write.bucketBy(NUM_BUCKETS, "user_id").sortBy("user_id").mode(
    "overwrite"
).saveAsTable("demo.orders_bucketed")

# Read back and join on user_id — planner can exploit matching bucket specs
joined = spark.table("demo.orders_bucketed").join(
    spark.table("demo.users_bucketed"),
    "user_id",
    "inner",
)
joined.show()
```

`sortBy` is optional but common: rows within each bucket are ordered by the same column(s), which helps sort-merge style steps inside a bucket without reshuffling everything.

### Scala — same idea

```scala
val numBuckets = 64

users.write
  .bucketBy(numBuckets, "user_id")
  .sortBy("user_id")
  .mode("overwrite")
  .saveAsTable("demo.users_bucketed")

orders.write
  .bucketBy(numBuckets, "user_id")
  .sortBy("user_id")
  .mode("overwrite")
  .saveAsTable("demo.orders_bucketed")

val joined = spark.table("demo.orders_bucketed")
  .join(spark.table("demo.users_bucketed"), Seq("user_id"), "inner")
```

### SQL (Hive metastore style)

```sql
-- Same clustered column(s) and bucket count as your other table when you intend
-- to join on user_id.
CREATE TABLE demo.users_bucketed (
  user_id INT,
  name    STRING
)
CLUSTERED BY (user_id) INTO 64 BUCKETS
STORED AS PARQUET;

CREATE TABLE demo.orders_bucketed (
  order_id INT,
  user_id  INT,
  amount   DOUBLE
)
CLUSTERED BY (user_id) INTO 64 BUCKETS
STORED AS PARQUET;

INSERT OVERWRITE TABLE demo.users_bucketed
SELECT * FROM demo.users_staging;

INSERT OVERWRITE TABLE demo.orders_bucketed
SELECT * FROM demo.orders_staging;

SELECT o.order_id, u.name, o.amount
FROM demo.orders_bucketed o
JOIN demo.users_bucketed u ON o.user_id = u.user_id;
```

### What “wrong” looks like (no bucket alignment)

```python
# Table A: 64 buckets on user_id
df_a.write.bucketBy(64, "user_id").mode("overwrite").saveAsTable("demo.a")

# Table B: 32 buckets on user_id — does NOT match A; join optimization is lost
df_b.write.bucketBy(32, "user_id").mode("overwrite").saveAsTable("demo.b")

# Table C: 64 buckets on order_id — wrong key vs a join on user_id
df_c.write.bucketBy(64, "order_id").mode("overwrite").saveAsTable("demo.c")
```

Match **column**, **count**, and **types** to the join you care about; verify the physical plan (e.g. `EXPLAIN EXTENDED` / Spark UI) when tuning.


Yes, there is a direct relationship: when Spark reads bucketed data, the number of tasks created is equal to the number of buckets defined in the table metadata. [1, 2, 3]
## Key Mechanics of Bucketed Reads

* 1 Task per Bucket: Spark assigns all files belonging to a single bucket to exactly one task. For example, if you have 30 buckets, Spark will spawn 30 tasks to read that data, regardless of how many physical files make up each bucket. [2, 3]
* Pre-Shuffled Advantage: Because data is already grouped by the bucket key, Spark can often skip the expensive "Shuffle" phase during joins or aggregations. This is because each task already holds all the data for its specific hash-key range. [4, 5, 6]
* Parallelism Limitations: The number of buckets acts as a hard limit on read parallelism. If you have a massive table but only 4 buckets, Spark will only use 4 tasks to read it, which may leave your cluster underutilized and lead to slow performance. [2, 3, 7, 8]

## Why "Number of Buckets" $\neq$ "Number of Files"
While reading uses one task per bucket, writing can create many more files: [9, 10, 11]

* The Calculation: The total number of files created during a write is typically $\text{number of buckets} \times \text{number of write tasks}$.
* The Result: If 10 tasks write to a table with 100 buckets, you could end up with 1,000 files. Spark's read process will still use 100 tasks (one for each bucket), but each of those tasks will have to open and read 10 different files. [2, 8, 9, 10, 12]

## Best Practices

* Match Cores to Buckets: Aim for a bucket count that is a multiple of your available executor cores to ensure optimal CPU usage.
* Bucket Size: Try to keep individual buckets large enough (e.g., matching or exceeding the 128 MB HDFS block size) so that tasks aren't finishing too quickly, which creates overhead. [2, 3, 13, 14, 15]

Would you like to know how to verify the number of tasks in the Spark UI while reading a bucketed table?

[1] [https://stackoverflow.com](https://stackoverflow.com/questions/48328709/spark-bucketing-read-performance)
[2] [https://stackoverflow.com](https://stackoverflow.com/questions/48328709/spark-bucketing-read-performance)
[3] [https://stackoverflow.com](https://stackoverflow.com/questions/48328709/spark-bucketing-read-performance)
[4] [https://www.youtube.com](https://www.youtube.com/watch?v=dv7IIYuQOXI&t=32)
[5] [https://www.youtube.com](https://www.youtube.com/watch?v=2EF-w5JLi-0)
[6] [https://www.youtube.com](https://www.youtube.com/watch?v=1kWl6d1yeKA&t=3)
[7] [https://medium.com](https://medium.com/data-science/best-practices-for-bucketing-in-spark-sql-ea9f23f7dd53)
[8] [https://medium.com](https://medium.com/analytics-vidhya/spark-bucketing-is-not-as-simple-as-it-looks-c74f105f4af0)
[9] [https://stackoverflow.com](https://stackoverflow.com/questions/48585744/why-is-spark-saveastable-with-bucketby-creating-thousands-of-files)
[10] [https://www.linkedin.com](https://www.linkedin.com/pulse/bucketing-apache-spark-part-2-sergey-senigov-lvw8c)
[11] [https://books.japila.pl](https://books.japila.pl/spark-sql-internals/bucketing/)
[12] [https://medium.com](https://medium.com/analytics-vidhya/spark-bucketing-is-not-as-simple-as-it-looks-c74f105f4af0)
[13] [https://www.youtube.com](https://www.youtube.com/watch?v=_6hKj1QvAr4&t=55)
[14] [https://www.youtube.com](https://www.youtube.com/watch?v=_6hKj1QvAr4&t=55)
[15] [https://www.onehouse.ai](https://www.onehouse.ai/blog/top-5-tips-for-scaling-apache-spark)

