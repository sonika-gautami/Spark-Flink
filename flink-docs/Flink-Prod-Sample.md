### 🏗️ 1. Production-Grade Project Structure
```
flink-pipeline/
├── job/
│   ├── FraudDetectionJob.java
│
├── config/
│   ├── application.properties
│
├── model/
│   ├── Event.java
│   ├── EnrichedEvent.java
│
├── source/
│   ├── KafkaSourceFactory.java
│
├── transform/
│   ├── ParsingFlatMap.java
│   ├── FraudRulesBroadcastProcess.java
│   ├── AggregationFunction.java
│   ├── MetricsProcessFunction.java
│
├── sink/
│   ├── KafkaSinkFactory.java
│   ├── JdbcSinkFactory.java
│
├── util/
│   ├── ConfigLoader.java
│
└── test/
    ├── FraudPipelineTest.java
```
👉 This separation keeps:
- business logic isolated
- testable units
- reusable connectors


### 💡 2. Real Use Case: Fraud Detection Pipeline
Flow:
```
Kafka (transactions)
→ Parse
→ Enrich (user risk profile via async DB/API)
→ Filter invalid
→ Apply dynamic fraud rules (broadcast)
→ Window aggregation (per user)
→ Detect anomaly
→ Sink (DB + Kafka + DLQ)
```

### 🧾 3. Event Model
```
public class Event {
    public String userId;
    public double amount;
    public long timestamp;
}
```

### ⏱️ 4. Event Time + Watermarks
```
WatermarkStrategy<Event> wmStrategy = 
WatermarkStrategy
    .<Event>forBoundedOutOfOrderness(Duration.ofSeconds(10))
    .withTimestampAssigner((event, ts) -> event.timestamp);
```
👉 Handles late events properly.


### 🔄 5. Async Enrichment (VERY IMPORTANT IN PROD)

Avoid blocking calls.
```java
DataStream<EnrichedEvent> enriched =
    AsyncDataStream.unorderedWait(
        parsedStream,
        new RichAsyncFunction<Event, EnrichedEvent>() {

            @Override
            public void asyncInvoke(Event event, ResultFuture<EnrichedEvent> future) {
                // Simulate async DB/API call
                CompletableFuture
                    .supplyAsync(() -> fetchUserProfile(event.userId))
                    .thenAccept(profile -> {
                        future.complete(
                            Collections.singleton(new EnrichedEvent(event, profile))
                        );
                    });
            }
        },
        5, TimeUnit.SECONDS, 100
    );
```
👉 Critical for:
- DB lookups
- external APIs

### 📡 6. Broadcast Fraud Rules
```java
MapStateDescriptor<String, Double> rulesState =
    new MapStateDescriptor<>("rules", String.class, Double.class);
```
Example:
- "max_txn_amount" → 10000

🧠 Apply Rules
```java
enriched
  .connect(rulesBroadcastStream)
  .process(new BroadcastProcessFunction<EnrichedEvent, Rule, EnrichedEvent>() {

      @Override
      public void processElement(EnrichedEvent event, ReadOnlyContext ctx, Collector<EnrichedEvent> out) throws Exception {
          Double max = ctx.getBroadcastState(rulesState).get("max_txn_amount");

          if (event.amount > max) {
              out.collect(event);
          }
      }

      @Override
      public void processBroadcastElement(Rule rule, Context ctx, Collector<EnrichedEvent> out) throws Exception {
          ctx.getBroadcastState(rulesState).put(rule.key, rule.value);
      }
  });
```

### 🪟 7. Window Aggregation (Event Time)
```java
DataStream<Tuple2<String, Double>> aggregated =
    stream
        .keyBy(e -> e.userId)
        .window(TumblingEventTimeWindows.of(Time.minutes(5)))
        .aggregate(new AggregateFunction<Event, Double, Double>() {
            public Double createAccumulator() { return 0.0; }
            public Double add(Event value, Double acc) { return acc + value.amount; }
            public Double getResult(Double acc) { return acc; }
            public Double merge(Double a, Double b) { return a + b; }
        });
```


### ⚠️ 8. Side Output (Dead Letter Queue)
```java
OutputTag<Event> invalidTag = new OutputTag<Event>("invalid"){};

SingleOutputStreamOperator<Event> validated =
    stream.process(new ProcessFunction<Event, Event>() {
        @Override
        public void processElement(Event value, Context ctx, Collector<Event> out) {
            if (value.userId == null) {
                ctx.output(invalidTag, value);
            } else {
                out.collect(value);
            }
        }
    });

DataStream<Event> dlq = validated.getSideOutput(invalidTag);
```
👉 Send dlq → Kafka DLQ topic

### 📊 9. Metrics + Logging
```java
public class MetricsProcess extends ProcessFunction<Event, Event> {

    private transient Counter counter;

    @Override
    public void open(Configuration parameters) {
        counter = getRuntimeContext()
                .getMetricGroup()
                .counter("events_processed");
    }

    @Override
    public void processElement(Event value, Context ctx, Collector<Event> out) {
        counter.inc();
        out.collect(value);
    }
}
```

### 🗄️ 10. Sinks

JDBC Sink
- Use batching
- Avoid per-record writes

Kafka Sink
- Use exactly-once semantics
```java
KafkaSink<String> sink = KafkaSink.<String>builder()
    .setBootstrapServers("localhost:9092")
    .setTransactionalIdPrefix("txn-")
    .setRecordSerializer(...)
    .build();
```

### ⚙️ 11. Config-Driven Job
```java
ParameterTool params = ParameterTool.fromPropertiesFile("application.properties");

String topic = params.get("input.topic");
```
👉 Supports:
- env-based deployment
- dynamic tuning


### 🧪 12. Testing Strategy
Unit Testing Operators  - OneInputStreamOperatorTestHarness
Integration Testing:
- Use embedded Kafka (Testcontainers)
- Run mini cluster: MiniClusterWithClientResource 
```java
@RegisterExtension
static final MiniClusterExtension flinkCluster =
    new MiniClusterExtension(
        new MiniClusterResourceConfiguration.Builder()
            .setNumberTaskManagers(1)
            .setNumberSlotsPerTaskManager(2)
            .build()
    );
```

### 💾 13. Checkpointing Deep Dive
```java
env.enableCheckpointing(10000);

env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000);
env.getCheckpointConfig().setCheckpointTimeout(60000);
```
Backends:

✔ EmbeddedRocksDBStateBackend (Production)
- Large state
- Fault tolerant

✔ HashMapStateBackend
- Testing only

### 🔁 14. Stateful vs Stateless (Real Insight)
Stateless
- Easy scaling
- No recovery cost

Stateful
Requires:
- checkpoint tuning
- state backend
- serialization care

👉 Most real pipelines are stateful

### 🔑 15. Keyed vs Non-Keyed
Keyed
Enables:
aggregation
per-user state
timers
Non-keyed
Broadcast/global ops

👉 Always think:

"What is my key?"


### 🚨 16. Production Pitfalls

❌ Key Skew
- Fix:
    - salting
    - custom partitioning

❌ Backpressure
- Watch:
    - Flink UI
    - Kafka lag

❌ Large State
- Fix:
  - TTL
  - RocksDB tuning

❌ Serialization Issues
- Use:
    - POJO / Avro
    - avoid Kryo fallback


### 📈 17. Observability
- Integrate:
  - Prometheus
  - Grafana
  - Logs (ELK)


### 🧠 Final Senior Takeaways
- Async I/O is non-negotiable
- Broadcast state = dynamic control plane
- Event-time correctness = real streaming
- Checkpoint tuning = stability
- Key design = scalability