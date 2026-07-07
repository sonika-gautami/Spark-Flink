# Telecom Traffic Analytics Pipeline (Spark + Hive)

Kafka (RADIUS + Flow) → thin Spark Structured Streaming ingest → Hive bronze →
Spark **batch** temporal-join + tower enrich + 10-min aggregation → Hive **gold**
cube + RoaringBitmap unique-MSISDN sets.

```
Kafka ──► StreamingIngestJob ──► bronze_flow / bronze_radius (Hive, ORC)
tower file ─────────────────────► dim_tower
                                       │
                EnrichmentBatchJob (per dt,hour):
                  RADIUS Start/Stop ─► sessions[start,end]   (SessionBuilder)
                  flow ⋈ sessions (ip + time-range, broadcast)
                  ⋈ dim_tower (cell_id)  ⋈ dim_subscriber (msisdn→id)
                  groupBy 10-min × dims
                       │
        ┌──────────────┴───────────────┐
        ▼                               ▼
 gold_traffic_10min            gold_traffic_10min_msisdn_bm
 (metrics + exact uniq_users)  (RoaringBitmap(msisdn_id) per group_id)
```

## Layout
| Path | Purpose |
|------|---------|
| `build.sbt` | deps + fat-jar assembly |
| `Schemas.scala` | source/table schemas, grain, tunables |
| `Dimensions.scala` | UA/URL → browser/os/host/fqdn UDFs (stubs — replace) |
| `SessionBuilder.scala` | RADIUS → closed sessions, IP-reuse + missing-Stop handling |
| `RoaringUDAF.scala` | exact, reaggregatable unique-MSISDN sets (count + list + rollup) |
| `EnrichmentBatchJob.scala` | main batch job |
| `SubscriberDictionaryJob.scala` | msisdn → dense int id (single-writer!) |
| `StreamingIngestJob.scala` | thin Kafka → bronze |
| `ddl/hive_tables.sql` | all tables |
| `k8s/spark-application-batch.yaml` | spark-operator manifest |

## Build & run
```bash
sbt clean test assembly          # -> target/scala-2.12/telecom-traffic-pipeline-assembly-0.1.0.jar
# 1. create tables
beeline -f ddl/hive_tables.sql
# 2. seed dictionary, then run a bin
spark-submit --class com.ntt.traffic.SubscriberDictionaryJob <jar> 2026-06-01
spark-submit --class com.ntt.traffic.EnrichmentBatchJob      <jar> 2026-06-01 9
# 3. stats + materialized views + compaction (schedule this)
beeline -f ddl/optimize.sql
# on K8s: kubectl apply -f k8s/spark-application-batch.yaml
```

## Optimizations applied
| Lever | Where | Notes |
|-------|-------|-------|
| Partition pruning | all tables `PARTITIONED BY (dt,hour)` | coarse, always-filtered keys |
| ORC bloom filters | `hive_tables.sql` + batch write options | stripe skipping on high-card cols (`src_ip`,`cell_id`,`host`,`fqdn`,`group_id`,`msisdn`) |
| Bucketing | gold + bitmap on `group_id`; `dim_subscriber` on `msisdn_id` | bucketed/SMB joins; see cross-engine caveat below |
| ZSTD compression | all tables | better ratio than Snappy; bronze streaming uses Snappy (write-CPU), batch rewrites ZSTD |
| File sizing | `maxRecordsPerFile`, `advisoryPartitionSizeInBytes` | avoid small files |
| Compaction | `optimize.sql` (`CONCATENATE`) | merge streaming small files |
| Statistics / CBO | batch job `ANALYZE`, `optimize.sql`, `cbo.enabled` | join order/size + Trino CBO |
| AQE skew handling | batch job + k8s conf | `src_ip`/`cell_id` join skew |
| Broadcast joins | `broadcast()` + `autoBroadcastJoinThreshold` | small RADIUS/tower/subscriber dims |
| Materialized views | `optimize.sql` | recurring rollups (legacy-index replacement) |
| Dynamic filtering | Trino runtime (default on) | fact-table probe pruning at query time |

⚠️ **Bucketing cross-engine caveat:** Spark's `bucketBy` uses Spark (Murmur3) hashing, which is **not** compatible with Hive's bucket hashing. Spark-side reads/joins get bucket pruning; **Hive/Trino generally will not** recognize Spark-written buckets. For Hive/Trino bucket pruning, create the `CLUSTERED BY` tables (DDL) and INSERT via Hive. Partition pruning, ORC bloom filters, and ZSTD work across all engines regardless.


## Query the unique-MSISDN list (requirement)
```sql
-- list of unique MSISDNs for a group:
SELECT s.msisdn
FROM gold_traffic_10min_msisdn_bm bm
LATERAL VIEW explode(rb_to_array(bm.msisdn_bitmap)) t AS msisdn_id
JOIN dim_subscriber s ON s.msisdn_id = t.msisdn_id
WHERE bm.group_id = :g;

-- roll 10-min unique users up to hourly with NO raw rescan:
SELECT dt, hour, rb_cardinality(rb_merge(msisdn_bitmap)) AS uniq_users
FROM gold_traffic_10min_msisdn_bm GROUP BY dt, hour;
```

## ⚠️ Honest caveats (read before trusting this)
1. **Not compiled here.** This was authored without a Maven-reachable build env; review,
   `sbt test assembly`, and fix any API drift against YOUR exact Spark version.
2. **RoaringBitmap vs Spark’s bundled copy.** Spark ships RoaringBitmap internally. On
   `LinkageError`, align the version or shade (see commented `assemblyShadeRules`).
3. **`spark-alchemy` deliberately avoided.** `uniq_sessions`/`uniq_ips` use Spark’s native
   `approx_count_distinct` (NOT reaggregatable). For reaggregatable rollups of those, swap in
   HLL sketches (spark-alchemy or Apache DataSketches) — both add version-compat risk.
4. **Dictionary concurrency.** `SubscriberDictionaryJob` must be a single writer or use
   disjoint id ranges; concurrent runs WILL assign duplicate ids and corrupt bitmaps.
5. **Field names are reconstructed** from the design discussion, not a confirmed contract.
6. **Open items unchanged:** `total duration` source (RADIUS Acct-Session-Time vs flow
   timestamps), throughput unit (bytes/s here), and whether bronze is on HDFS or S3.
