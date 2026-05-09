val env = StreamExecutionEnvironment.getExecutionEnvironment
env.enableCheckpointing(10000)

// Kafka Source
val source: KafkaSource[String] = KafkaSource.builder[String]
  .setBootstrapServers("localhost:9092")
  .setTopics("input-topic")
  .setGroupId("flink-group")
  .setValueOnlyDeserializer(new SimpleStringSchema)
  .build()

val stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka")

val result =
  stream
    .filter(_.nonEmpty)
    .flatMap(_.split(","))
    .map((_, 1))
    .keyBy(_._1)
    .sum(1)