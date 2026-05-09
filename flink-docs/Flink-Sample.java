StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

// Enable checkpointing
env.enableCheckpointing(10000);

// 1. Kafka Source
KafkaSource<String> source = KafkaSource.<String>builder()
        .setBootstrapServers("localhost:9092")
        .setTopics("input-topic")
        .setGroupId("flink-group")
        .setValueOnlyDeserializer(new SimpleStringSchema())
        .build();

DataStream<String> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source");

// 2. Filter
DataStream<String> filtered = stream.filter(value -> value != null && !value.isEmpty());

// 3. FlatMap
DataStream<String> flatMapped = filtered.flatMap((String value, Collector<String> out) -> {
    for (String word : value.split(",")) {
        out.collect(word);
    }
}).returns(String.class);

// 4. Map
DataStream<Tuple2<String, Integer>> mapped = flatMapped
        .map(word -> Tuple2.of(word, 1))
        .returns(Types.TUPLE(Types.STRING, Types.INT));

// 5. Broadcast Filter (metadata driven)
MapStateDescriptor<String, String> broadcastStateDescriptor =
        new MapStateDescriptor<>("config", String.class, String.class);

DataStream<Tuple2<String, Integer>> broadcastFiltered =
        mapped.connect(env.fromElements("allowed_word").broadcast(broadcastStateDescriptor))
                .process(new BroadcastProcessFunction<Tuple2<String, Integer>, String, Tuple2<String, Integer>>() {

                    @Override
                    public void processElement(Tuple2<String, Integer> value, ReadOnlyContext ctx, Collector<Tuple2<String, Integer>> out) throws Exception {
                        ReadOnlyBroadcastState<String, String> state = ctx.getBroadcastState(broadcastStateDescriptor);
                        if (state.contains(value.f0)) {
                            out.collect(value);
                        }
                    }

                    @Override
                    public void processBroadcastElement(String value, Context ctx, Collector<Tuple2<String, Integer>> out) throws Exception {
                        ctx.getBroadcastState(broadcastStateDescriptor).put(value, value);
                    }
                });

// 6. Aggregation (keyed)
DataStream<Tuple2<String, Integer>> aggregated =
        broadcastFiltered
                .keyBy(value -> value.f0)
                .sum(1);

// 7. Extra Processing (logging + metrics)
DataStream<Tuple2<String, Integer>> processed =
        aggregated.process(new ProcessFunction<Tuple2<String, Integer>, Tuple2<String, Integer>>() {

            private transient Counter counter;

            @Override
            public void open(Configuration parameters) {
                counter = getRuntimeContext()
                        .getMetricGroup()
                        .counter("processed_records");
            }

            @Override
            public void processElement(Tuple2<String, Integer> value, Context ctx, Collector<Tuple2<String, Integer>> out) {
                counter.inc();
                System.out.println("Processed: " + value);
                out.collect(value);
            }
        });

// 8. DB Sink (JDBC example)
processed.addSink(new JdbcSink(...)); // configure insert query

// 9. Kafka Sink
KafkaSink<String> kafkaSink = KafkaSink.<String>builder()
        .setBootstrapServers("localhost:9092")
        .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                .setTopic("output-topic")
                .setValueSerializationSchema(new SimpleStringSchema())
                .build())
        .build();

processed
        .map(value -> value.f0 + ":" + value.f1)
        .sinkTo(kafkaSink);

env.execute("Flink Streaming Pipeline");