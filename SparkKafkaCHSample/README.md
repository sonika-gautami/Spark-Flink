# Spark Structured Streaming Pipeline

Production-grade Spark 3.5 / Scala 2.12 pipeline that reads 200k events/sec from Kafka,
applies filter → enrich → flatten → window aggregation, and writes to Kafka + ClickHouse.

---

## Architecture

```
Kafka (raw-events)
    │
    ▼  maxOffsetsPerTrigger=120k (backpressure)
KafkaSource.read() + parse()   ← JSON deserialisation, null-safe
    │
    ▼  Stage 1
RecordFilter                   ← drop nulls, bad types, time range, UUID check
    │
    ▼  Stage 2
EnrichmentJoin                 ← broadcast join with user + event dim tables
    │
    ▼  Stage 3
ArrayFlattener                 ← explode_outer(items) → one row per line item
    │
    ▼  Stage 4
WindowAggregator               ← 5-min tumbling window, 10-min watermark
    │
    ├──▶ Sinks.writeToKafka      → topic: enriched-events
    │
    └──▶ Sinks.writeToClickHouse → foreachBatch + bulk JDBC insert
                                   (ReplacingMergeTree dedup on restart)

Side channels:
  StreamingMetricsListener → Prometheus :8090 → Grafana
  Checkpoint WAL → S3 (offset + state store)
```

---

## File Structure

```
spark-streaming-pipeline/
├── build.sbt                                         # SBT build + dependencies
├── project/plugins.sbt                               # sbt-assembly, scalafmt
├── src/
│   ├── main/
│   │   ├── resources/
│   │   │   ├── application.conf                      # Typesafe config (env var substitution)
│   │   │   └── logback.xml                           # Structured JSON logging
│   │   └── scala/com/pipeline/
│   │       ├── config/
│   │       │   ├── PipelineConfig.scala              # All config knobs in one case class
│   │       │   └── Schemas.scala                     # All StructType definitions
│   │       ├── filter/
│   │       │   └── RecordFilter.scala                # Stage 1: validity predicates
│   │       ├── enrichment/
│   │       │   └── EnrichmentJoin.scala              # Stage 2: broadcast dim joins
│   │       ├── flatten/
│   │       │   └── ArrayFlattener.scala              # Stage 3: explode_outer(items)
│   │       ├── aggregate/
│   │       │   └── WindowAggregator.scala            # Stage 4: watermarked window agg
│   │       ├── sinks/
│   │       │   └── Sinks.scala                       # Kafka + ClickHouse writeStream
│   │       ├── metrics/
│   │       │   └── StreamingMetricsListener.scala    # Prometheus exporter
│   │       └── job/
│   │           ├── SparkSessionBuilder.scala         # Production Spark config
│   │           ├── KafkaSource.scala                 # readStream + JSON parse
│   │           └── StreamingPipeline.scala           # main() — wires everything
│   └── test/
│       └── scala/com/pipeline/
│           └── PipelineStageTests.scala              # Unit tests (local Spark)
├── clickhouse/
│   └── schema.sql                                    # DDL + operational queries
└── k8s/
    └── spark-application.yaml                        # k8s Spark Operator CRD + Prometheus alerts
```

---

## Build

```bash
# Compile
sbt compile

# Run tests
sbt test

# Build fat JAR for spark-submit
sbt assembly
# Output: target/scala-2.12/spark-streaming-pipeline-1.0.0-assembly.jar
```

---

## Run locally (dev mode)

```bash
# Start local Kafka + ClickHouse via Docker
docker-compose up -d   # (add your own docker-compose.yml)

# Set env vars
export KAFKA_BROKERS=localhost:9092
export KAFKA_SOURCE_TOPIC=raw-events
export KAFKA_SINK_TOPIC=enriched-events
export KAFKA_SECURITY_PROTOCOL=PLAINTEXT
export KAFKA_JAAS_CONFIG=""
export SPARK_CHECKPOINT_BASE=/tmp/spark-checkpoints
export CLICKHOUSE_JDBC_URL=jdbc:clickhouse://localhost:8123/default
export CLICKHOUSE_TABLE=events_aggregated
export CLICKHOUSE_USER=default
export CLICKHOUSE_PASSWORD=""

# Run
spark-submit \
  --master local[4] \
  --class com.pipeline.job.StreamingPipeline \
  target/scala-2.12/spark-streaming-pipeline-1.0.0-assembly.jar
```

---

## Deploy on Kubernetes (Spark Operator)

```bash
# Create secrets
kubectl create secret generic kafka-credentials \
  --from-literal=brokers="kafka:9092" \
  --from-literal=jaas-config="..." \
  -n data-platform

kubectl create secret generic clickhouse-credentials \
  --from-literal=jdbc-url="jdbc:clickhouse://clickhouse:8123/default" \
  --from-literal=user="pipeline_user" \
  --from-literal=password="..." \
  -n data-platform

# Deploy
kubectl apply -f k8s/spark-application.yaml

# Monitor
kubectl get sparkapplication -n data-platform
kubectl logs -n data-platform -l spark-role=driver -f
```

---

## Horizontal Scaling

| Data rate | Kafka partitions | Executor instances | Executor cores | Total cores |
|-----------|-----------------|-------------------|----------------|-------------|
| 200k/s    | 12              | 6                 | 4              | 24          |
| 500k/s    | 24              | 12                | 4              | 48          |
| 1M/s      | 48              | 24                | 4              | 96          |
| 2M/s      | 96              | 24                | 4              | 96 + ClickHouse sharding |

**No code changes needed.** Scale by:
1. Increase Kafka partition count on the source topic.
2. Update `KAFKA_PARTITIONS` env var + executor `instances` in the k8s CRD.
3. For ClickHouse: add shards and switch to `Distributed` table engine.

---

## Late Record Handling

```
withWatermark("event_time", "10 minutes")

Timeline:
  max event_time seen:  12:25
  watermark:            12:15  (= 12:25 - 10 min)

  Window 12:10–12:15 → window_end(12:15) == watermark(12:15) → OPEN (edge case, still accepted)
  Window 12:05–12:10 → window_end(12:10) < watermark(12:15)  → CLOSED (late records DROPPED)
  Window 12:00–12:05 → window_end(12:05) < watermark(12:15)  → CLOSED (late records DROPPED)

Alert: spark_watermark_lag_sec > 600 for 5m → late record storm approaching tolerance limit.
```

---

## Observability

| Metric | Alert threshold | Meaning |
|--------|----------------|---------|
| `spark_input_rows_per_sec` | < 10k → critical | Throughput, Kafka health |
| `spark_batch_duration_ms` | > 2000 → warning | Processing latency |
| `spark_watermark_lag_sec` | > 600 → warning | Late record storm |
| `spark_state_rows_total` | growing unboundedly → critical | Watermark stuck |
| `spark_batch_errors_total` | any increase → critical | Query crashed |
| `kafka_consumergroup_lag` | > 5M → warning | Not keeping up with input |

Grafana dashboard: import `k8s/grafana-dashboard.json` (see Prometheus alerts in `k8s/spark-application.yaml`).

---

## Restart Safety

| Component | Mechanism | Guarantees |
|-----------|-----------|------------|
| Kafka offsets | WAL in S3 checkpoint | Resume from exact last committed offset |
| Aggregation state | RocksDB snapshot in S3 | Windows survive restart |
| ClickHouse writes | `ReplacingMergeTree(written_at)` | Re-sent rows deduplicated on merge |
| Kafka writes | `enable.idempotence=true` | Kafka deduplicates on producer sequence |

Result: **at-least-once delivery** with application-level deduplication → effectively exactly-once for analytics workloads.
