# Flink Kafka → ClickHouse Pipeline (Java)

Flink Java module that mirrors the `SparkKafkaCHSample` stages:

Kafka (raw-events) → **filter → enrich → flatten(items) → 5-min tumbling window (10-min watermark)** → sinks:
- Kafka topic: `enriched-events`
- ClickHouse table: `events_aggregated` (bulk JDBC inserts)

## Build

```bash
cd FlinkKafkaCHSample
mvn -q -DskipTests package
```

Output fat JAR:
- `target/flink-kafka-clickhouse-pipeline-1.0.0-shaded.jar`

## Run locally

Set env vars (same names as the Spark sample where possible):

```bash
export KAFKA_BROKERS=localhost:9092
export KAFKA_SOURCE_TOPIC=raw-events
export KAFKA_SINK_TOPIC=enriched-events
export KAFKA_CONSUMER_GROUP=flink-event-pipeline
export KAFKA_SECURITY_PROTOCOL=PLAINTEXT
export KAFKA_SASL_MECHANISM=PLAIN
export KAFKA_JAAS_CONFIG=""

export CLICKHOUSE_JDBC_URL=jdbc:clickhouse://localhost:8123/default
export CLICKHOUSE_TABLE=events_aggregated
export CLICKHOUSE_USER=default
export CLICKHOUSE_PASSWORD=""

export WINDOW_DURATION_MINUTES=5
export WATERMARK_DELAY_MINUTES=10
```

Run (local JVM execution):

```bash
java -jar target/flink-kafka-clickhouse-pipeline-1.0.0-shaded.jar
```

## ClickHouse DDL

Create the table before running:
- `clickhouse/schema.sql`

