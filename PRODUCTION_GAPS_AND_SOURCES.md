# Production gaps & sources (SparkKafkaCHSample + FlinkKafkaCHSample)

This repo contains examples of Kafka → processing → ClickHouse pipelines. Below are common **production gaps**, why they matter, and **sources** to back the recommendations. The “Applied in repo?” column reflects what has been implemented in `FlinkKafkaCHSample` by this change-set.

## 1) Data contracts & schema evolution

- **Gap**: Raw JSON without a schema contract/versioning makes producers/consumers brittle and increases silent data corruption risk.
- **Recommended**: Use a schema format (Avro/Protobuf/JSON Schema) + a schema registry + compatibility rules; include explicit `event_id`, `schema_version`, and `event_time`.
- **Applied in repo?**: Not implemented (doc-only).
- **Sources**
  - Kafka ecosystem guidance on schema registry & evolution (Confluent, widely used): `https://docs.confluent.io/platform/current/schema-registry/index.html`
  - Flink formats & serialization (for structured formats rather than ad-hoc JSON): `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/connectors/table/formats/`

## 2) Bad record handling (DLQ) & observability of data quality

- **Gap**: Parse/validation failures dropped silently → hidden data loss.
- **Recommended**: Route invalid messages to a **DLQ topic** with payload + error reason; add metrics for DLQ rate.
- **Applied in repo?**: Implemented in `FlinkKafkaCHSample` (DLQ Kafka sink + side output).
- **Sources**
  - Flink side outputs (typical pattern for DLQ): `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/dev/datastream/side_output/`
  - Flink Kafka connector docs (sink/source patterns): `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/connectors/datastream/kafka/`

## 3) Checkpointing/state durability and recovery

- **Gap**: No explicit durable checkpoint location/state choices → restarts may not be recoverable across nodes.
- **Recommended**: Configure checkpointing interval, timeout, min pause, and a durable checkpoint storage (S3/HDFS/etc). Use savepoints for upgrades.
- **Applied in repo?**: Implemented (configurable checkpoint storage path; baseline checkpoint settings).
- **Sources**
  - Flink checkpointing: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/ops/state/checkpointing/`
  - Flink savepoints: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/ops/state/savepoints/`

## 4) Exactly-once semantics (end-to-end reality)

- **Gap**: “Exactly-once” often only holds for Kafka→Kafka; JDBC sinks are commonly **at-least-once**.
- **Recommended**:
  - Kafka sink: use transactional EOS with checkpoints.
  - ClickHouse: design **idempotency** (dedup keys, upserts/merge trees) or isolate writes behind a buffer topic.
- **Applied in repo?**: Kafka sink configured for EOS; ClickHouse uses at-least-once with recommended dedup engine (see schema).
- **Sources**
  - Flink Kafka sink delivery guarantees & transactions: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/connectors/datastream/kafka/#kafka-sink`
  - Flink checkpoint-based consistency model: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/learn-flink/fault_tolerance/`
  - ClickHouse `ReplacingMergeTree` for deduplication (engine behavior): `https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/replacingmergetree`

## 5) Sink backpressure and failure isolation

- **Gap**: A slow ClickHouse/JDBC sink can backpressure the whole job, increasing Kafka lag.
- **Recommended**: Separate sink concerns (buffer topic + writer job), set bounded retries/timeouts, and cap in-flight batches.
- **Applied in repo?**: Partial (bounded JDBC retries + configurable batch size). Buffer-topic pattern is doc-only.
- **Sources**
  - Flink backpressure troubleshooting: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/ops/monitoring/back_pressure/`
  - Flink JDBC connector: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/connectors/datastream/jdbc/`

## 6) Restart strategies and failure handling

- **Gap**: Default restart behavior may be suboptimal (restart loops or fail-fast).
- **Recommended**: Set restart strategy (fixed delay / failure rate), and define what errors are retriable vs fatal.
- **Applied in repo?**: Implemented (fixed-delay restart strategy).
- **Sources**
  - Flink restart strategies: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/ops/state/task_failure_recovery/`

## 7) Security and secrets handling

- **Gap**: Credentials/config often end up in plain env vars/logs.
- **Recommended**: Use secret managers (K8s Secrets, Vault), avoid logging secrets, enforce TLS.
- **Applied in repo?**: Partially (config supports SASL/TLS params; secret mgmt is deploy-layer).
- **Sources**
  - Kafka security configs (overview): `https://kafka.apache.org/documentation/#security`
  - Flink security basics: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/deployment/security/`

## 8) Metrics, dashboards, alerting

- **Gap**: Without metrics, you can’t detect lag, late events, sink errors, or checkpoint issues early.
- **Recommended**: Expose Flink metrics to Prometheus; alert on lag, checkpoint failures, watermark lag, sink error rate.
- **Applied in repo?**: Doc-only (implementation depends on deployment).
- **Sources**
  - Flink metrics: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/ops/metrics/`
  - Flink Prometheus reporter: `https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/deployment/metric_reporters/#prometheus`

