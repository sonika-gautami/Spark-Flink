# 🚀 Advanced Flink Streaming — Senior Engineer Deep Dive

---

# 1️⃣ Flink vs Spark Streaming (Architecture)

## Core Difference

| Aspect | Apache Flink | Apache Spark Streaming |
|------|-------------|------------------------|
| Processing Model | True streaming (record-by-record) | Micro-batch |
| Latency | Milliseconds | Seconds (typically) |
| State Handling | Native, continuous | Micro-batch state |
| Event Time | First-class citizen | Supported but less natural |
| Backpressure | Built-in | Limited |

---

## 🧠 Mental Model

### Flink
Event → Operator → Operator → Sink (continuous flow)

### Spark
Batch → Process → Output → Next Batch


---

## When to Use What?

### Use Flink when:
- Low latency is critical (fraud, trading, alerts)
- Complex event-time logic
- Stateful streaming

### Use Spark when:
- Heavy batch + streaming mix
- Existing Spark ecosystem

---

# 2️⃣ Production Tuning Checklist

---

## 🔧 Parallelism & Slots

- Parallelism = number of operator instances
- Slots = execution capacity per TaskManager

👉 Rule:
- parallelism <= total slots


---

## 💾 Memory Tuning

### Key components:
- Heap
- Managed memory (RocksDB)
- Network memory

### Example:
```yaml
taskmanager.memory.process.size: 8g
taskmanager.memory.managed.size: 3g
```


---

## ⚡ Network Buffers
```yaml
taskmanager.network.memory.fraction: 0.1
```


👉 Increase if:
- high throughput
- backpressure observed

---

## 🪨 RocksDB Optimization
```yaml
state.backend.rocksdb.memory.managed: true
state.backend.rocksdb.block.cache-size: 512mb
```


---

## 🔁 Checkpoint Tuning
```yaml
execution.checkpointing.interval: 10s
execution.checkpointing.min-pause: 5s
execution.checkpointing.timeout: 1m
execution.checkpointing.max-concurrent-checkpoints: 1
```


---

## 📉 Backpressure Debugging

Check:
- Flink UI (Backpressure tab)
- Kafka lag

Fix:
- Increase parallelism
- Optimize slow operators
- Async I/O

---

# 3️⃣ Scaling to 100M+ Events/sec

---

## 🧩 Key Design Principles

### 1. Partitioning Strategy
- Avoid hot keys
- Use:
    - hashing
    - key salting

---

### 2. Stateless First
- Push complexity downstream
- Minimize state

---

### 3. Async Everywhere
- No blocking DB/API calls

---

### 4. Use Efficient Serialization
- Avro / Protobuf
- Avoid Kryo fallback

---

### 5. Batch Writes
- Sink batching is mandatory

---

## 🏗️ Architecture Pattern
```yaml
Kafka (partitioned heavily)
↓
Flink (high parallelism)
↓
Intermediate Kafka (fan-out)
↓
Multiple downstream consumers
```


---

## 📌 Important Limits

| Component | Bottleneck |
|----------|-----------|
| Kafka partitions | throughput ceiling |
| Network | shuffle cost |
| RocksDB | disk I/O |
| Checkpointing | state size |

---

# 4️⃣ Exactly-Once End-to-End

---

## 🔁 Flow
```yaml
Kafka Source → Flink → Kafka Sink / DB
```


---

## ✅ Requirements

### 1. Checkpointing Enabled
```
EXACTLY_ONCE
```

---

### 2. Kafka Source
- Use committed offsets tied to checkpoints

---

### 3. Kafka Sink
```java
setTransactionalIdPrefix("txn-")
```


---

### 4. DB Sink

#### Problem:
Most DBs are NOT exactly-once.

#### Solutions:
- Idempotent writes (UPSERT)
- Primary key deduplication
- Two-phase commit sink (rare)

---

## ⚠️ Common Mistake
```yaml
Exactly-once ≠ end-to-end unless ALL components support it
```


---

# 5️⃣ Stateful vs Stateless (Real Production View)

---

## Stateless
- Easy scaling
- No checkpoint overhead

## Stateful
- Required for:
    - aggregations
    - joins
    - deduplication

---

## 💣 Hidden Cost of State

- Larger checkpoints
- Slower recovery
- More memory/disk usage

---

## 🧠 Strategy

- Keep state minimal
- Use TTL aggressively
- Prefer incremental aggregation

---

# 6️⃣ Keyed vs Non-Keyed Streams

---

## Keyed Streams
```java
stream.keyBy(userId)
```


Enables:
- per-key state
- timers
- aggregation

---

## Non-Keyed Streams
```java
stream.map(...)
```


Used for:
- stateless transforms
- broadcast logic

---

## ⚠️ Design Rule

> Bad key choice = bad scalability

---

# 7️⃣ Windowing Strategy

---

## Types

| Window | Use Case |
|------|--------|
| Tumbling | fixed intervals |
| Sliding | overlapping |
| Session | user activity |

---

## Example
```java
5-min tumbling window → per-user spend
```

---

## Pitfalls

- Late events
- Watermark misconfiguration

---

# 8️⃣ Failure & Recovery

---

## What Happens on Failure?

1. Task crashes
2. Restart triggered
3. State restored from checkpoint
4. Processing resumes

---

## Restart Strategies
```yaml
fixed-delay
failure-rate
no-restart
```


---

# 9️⃣ Observability (MUST HAVE)

---

## Metrics

- Throughput
- Latency
- Backpressure
- Checkpoint time

---

## Stack

- Prometheus
- Grafana
- Logs (ELK)

---

## Custom Metrics
```yaml
getRuntimeContext().getMetricGroup()
```

---

# 🔟 Real Production Checklist

---

## ✔ Before Deployment

- Checkpointing enabled
- Restart strategy configured
- Parallelism tuned
- Serialization verified
- Metrics enabled

---

## ✔ During Runtime

- Monitor lag
- Watch backpressure
- Track checkpoint duration

---

## ✔ After Failure

- Validate state recovery
- Check data duplication

---

# 🧠 Senior-Level Insights

---

## 1. Flink is a State Machine
Everything revolves around:
```
State + Time + Events
```

---

## 2. Throughput vs Latency Tradeoff
- More buffering → higher throughput
- Less buffering → lower latency

---

## 3. Key Design is EVERYTHING
Bad key = hot partitions = bottleneck

---

## 4. Async I/O is Mandatory
Without it:
```yaml
Pipeline = bottlenecked
```

---

## 5. Checkpointing is the Backbone
Bad checkpoint config = unstable system

---

# 📌 Final Thought

A production Flink pipeline is NOT just:
```yaml
Kafka → map → sink
```
It is:
```yaml
Distributed system + state management + fault tolerance + time semantics
```

---

