🔍 Explanation of Key Concepts

🔹 Broadcast State
Used when:
- Rules/configs change dynamically
- Example: fraud rules, feature flags


🔹 Keyed vs Non-Keyed Streams
- Keyed:
    Partitioned by key → enables state
- Non-keyed:
    Stateless / global ops
- 👉 Aggregations REQUIRE keyed streams

🔹 Stateful vs Stateless
- Stateless:	i.e map, filter
- Stateful:	i.e window, aggregation, process

🚀 Job Submission
Java:
```
ParameterTool params = ParameterTool.fromArgs(args);
env.getConfig().setGlobalJobParameters(params);
```

💾 Checkpointing

**Types:**
1. Checkpoint (lightweight)
    - For fault recovery
    - Stored in filesystem (HDFS/S3)
2. Savepoint (manual)
    - For upgrades/migrations

**Backends:**
1. HashMapStateBackend
   - Memory-based
   - Fast
   - Not scalable
2. EmbeddedRocksDBStateBackend
   - Disk-based (RocksDB)
   - Handles large state
   - Slightly slower
- 👉 Production → RocksDB

⚙️ Production Considerations

**MUST CONFIGURE**

✔ Checkpointing
```java
env.enableCheckpointing(10000);
env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
```

✔ Restart Strategy
```java
env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 10000));
```

✔ Backpressure handling
- **Monitor:**
  - TaskManager logs
  - Web UI

✔ Parallelism
```
env.setParallelism(4);
```

✔ Serialization
- Avoid Java serialization → use:
- POJO
- Avro / Protobuf

✔ Watermarks (for event-time)
- Critical for real-time correctness.

✔ State TTL
- Prevent memory leaks
```java
// Prevent memory leaks
StateTtlConfig ttlConfig = StateTtlConfig
    .newBuilder(Time.hours(1))
    .build();
```

🧠 Extra Senior-Level Notes

✔ Exactly-once Kafka
- Use:
  - transactional Kafka sink
  - checkpoint alignment

✔ Scaling
  - Key skew → biggest issue
  - Use rebalance / custom partitioning

✔ Observability
- Integrate:
    - Prometheus
    - Grafana

✔ Schema Evolution
- Use:
    - Avro + Schema Registry



