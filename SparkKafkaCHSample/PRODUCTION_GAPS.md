## SparkKafkaCHSample – production readiness gaps

This file lists **gaps** found in the current project and the corresponding **production recommendations**. Items marked **[FIXED]** are implemented in this repo as part of this change set.

---

## 1) Deployment / Kubernetes

- **Broken `SparkApplication` manifest (duplicate key)**: `k8s/spark-application.yaml` defines `spec.executor` twice (once for cores/instances and again for volumeMounts). In YAML the last one wins, so the first executor block is effectively lost and the manifest is invalid/incorrect.
  - **Impact**: executors may start with wrong resources or not start as expected.
  - **Recommendation**: merge into a single `executor:` block.
  - **Status**: **[FIXED]** (merged into one executor block; volumeMounts preserved).

- **Missing termination/lifecycle tuning in manifest**: graceful shutdown requires enough `terminationGracePeriodSeconds` and reasonable retries.
  - **Impact**: SIGTERM may cut micro-batch mid-flight, increasing replay and sink duplicates.
  - **Recommendation**: set pod termination grace and ensure driver handles SIGTERM (already has shutdown hook).
  - **Status**: partially addressed (code already uses graceful stop; manifest improvements can be added if you want operator-level settings).

---

## 2) Logging / Observability

- **README references `logback.xml`, but file is missing**: `README.md` describes JSON logging via Logback, but `src/main/resources/logback.xml` is not present.
  - **Impact**: logging format in prod becomes environment-dependent; hard to parse/alert.
  - **Recommendation**: include a concrete `logback.xml` for structured JSON logs and consistent log levels.
  - **Status**: **[FIXED]** (added `src/main/resources/logback.xml`).

- **Metrics listener label mismatch**: on termination, the Prometheus error counter increments with `event.id` (not the query name used elsewhere).
  - **Impact**: dashboards/alerts keyed by query name won’t correlate cleanly.
  - **Recommendation**: consistently label metrics by query name (or by id everywhere).
  - **Status**: recommended (not yet implemented in this pass; safe to adjust).

---

## 3) Configuration / Secrets / Environment separation

- **Kafka security defaults don’t match local dev guidance**: `application.conf` defaults to `SASL_SSL` but README local run uses `PLAINTEXT`.
  - **Impact**: “works out of the box” local run is fragile; new devs hit auth errors.
  - **Recommendation**: default to PLAINTEXT for dev, override to SASL_SSL via env in prod.
  - **Status**: **[FIXED]** (defaults updated to PLAINTEXT, env overrides remain).

- **Hard-coded enrichment metadata paths**: `EnrichmentJoin.loadMetadataTables` reads parquet from paths derived from `checkpointBase` (`.../../dim/...`).
  - **Impact**: couples unrelated storage concerns (checkpoint vs dim tables), brittle in prod, and potentially points to non-existent paths (especially if checkpoint is S3).
  - **Recommendation**: make enrichment sources explicit config values (env/secret), with validation.
  - **Status**: **[FIXED]** (added config keys for enrichment paths; loader uses them).

---

## 4) Streaming correctness / failure modes

- **ClickHouse foreachBatch triggers multiple full actions**: `isEmpty` + `count` + `.write` can re-scan the batch multiple times.
  - **Impact**: unnecessary compute + increased batch duration, especially at high throughput.
  - **Recommendation**: persist once per batch (or avoid `count()`), unpersist after write; keep idempotency behaviour.
  - **Status**: **[FIXED]** (persist per batch and avoid redundant scans).

- **Sink key/value typing for Kafka**: Kafka sink expects `key`/`value` as bytes; implicit casting can vary.
  - **Impact**: unexpected serialization or runtime errors if schema evolves.
  - **Recommendation**: explicitly cast to `STRING` then `BINARY` (or keep consistent `STRING` if consumers expect it).
  - **Status**: **[FIXED]** (explicitly cast to binary).

---

## 5) Repo hygiene / build & release

- **Build outputs checked into repo**: `target/` and `.idea/` exist under the project.
  - **Impact**: noisy diffs, larger repo, accidental shipping of build artifacts.
  - **Recommendation**: add `.gitignore` (and stop committing build output).
  - **Status**: recommended (not implemented because this workspace isn’t currently a git repo).

---

## Next recommended steps (not implemented yet)

- **Dead-letter queue (DLQ)**: capture corrupt JSON / filtered records with reason codes into a Kafka DLQ topic.
- **Schema management**: enforce schema evolution via Schema Registry (Avro/Protobuf) instead of raw JSON.
- **Backpressure tuning**: make `startingOffsets`, `minPartitions`, and fetch configs configurable; expose lag-based autoscaling signals.
- **ClickHouse write hardening**: add explicit timeouts and retry/backoff at the JDBC layer; consider `clickhouse-http` bulk insert if needed.
- **Security**: support TLS/mTLS to ClickHouse, rotate secrets, and ensure no secrets are logged (masking).

