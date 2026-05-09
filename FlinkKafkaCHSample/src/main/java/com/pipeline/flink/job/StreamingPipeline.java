package com.pipeline.flink.job;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.pipeline.flink.config.PipelineConfig;
import com.pipeline.flink.model.AggregatedEvent;
import com.pipeline.flink.model.EnrichedItemEvent;
import com.pipeline.flink.model.Event;
import com.pipeline.flink.model.Item;
import com.pipeline.flink.stages.Enrichment;
import com.pipeline.flink.stages.RecordFilter;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;

import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.Properties;
import java.util.List;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

public final class StreamingPipeline {
  private static final ObjectMapper MAPPER = new ObjectMapper()
      .registerModule(new JavaTimeModule())
      .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

  public static void main(String[] args) throws Exception {
    PipelineConfig cfg = PipelineConfig.load();

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.enableCheckpointing(cfg.streaming.checkpointIntervalMs);
    env.getCheckpointConfig().setCheckpointStorage(cfg.streaming.checkpointStorage);
    env.setRestartStrategy(RestartStrategies.fixedDelayRestart(cfg.streaming.restartAttempts, cfg.streaming.restartDelayMs));

    KafkaSource<String> source = KafkaSource.<String>builder()
        .setBootstrapServers(cfg.kafka.brokers)
        .setTopics(cfg.kafka.sourceTopic)
        .setGroupId(cfg.kafka.consumerGroupId)
        .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
        .setValueOnlyDeserializer(new SimpleStringSchema())
        .setProperty("security.protocol", cfg.kafka.securityProtocol)
        .setProperty("sasl.mechanism", cfg.kafka.saslMechanism)
        .setProperty("sasl.jaas.config", cfg.kafka.jaasConfig)
        .build();

    DataStream<String> raw = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source");

    final OutputTag<String> dlqTag = new OutputTag<String>("dlq-raw-json") {};

    SingleOutputStreamOperator<Event> parsed = raw
        .process(new ParseAndValidate(dlqTag))
        .returns(TypeInformation.of(new TypeHint<Event>() {}))
        .name("parse+validate");

    DataStream<Event> enriched = parsed
        .map(new Enrichment())
        .name("enrichment");

    DataStream<EnrichedItemEvent> flattened = enriched
        .flatMap(new FlattenItems())
        .returns(TypeInformation.of(new TypeHint<EnrichedItemEvent>() {}))
        .name("flatten-items");

    WatermarkStrategy<EnrichedItemEvent> wm = WatermarkStrategy
        .<EnrichedItemEvent>forBoundedOutOfOrderness(Duration.ofMinutes(cfg.streaming.watermarkDelayMinutes))
        .withTimestampAssigner((SerializableTimestampAssigner<EnrichedItemEvent>) (e, ts) -> e.eventTimeMs);

    DataStream<AggregatedEvent> aggregated = flattened
        .assignTimestampsAndWatermarks(wm)
        .keyBy(e -> e.userId + "|" + e.eventType + "|" + e.region)
        .window(TumblingEventTimeWindows.of(Time.minutes(cfg.streaming.windowDurationMinutes)))
        .process(new WindowAgg())
        .name("window-agg");

    KafkaSink<String> kafkaSink = KafkaSink.<String>builder()
        .setBootstrapServers(cfg.kafka.brokers)
        .setRecordSerializer(
            KafkaRecordSerializationSchema.builder()
                .setTopic(cfg.kafka.sinkTopic)
                .setValueSerializationSchema(new SimpleStringSchema())
                .build()
        )
        .setKafkaProducerConfig(KafkaSecurity.props(cfg))
        .setDeliverGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .setTransactionalIdPrefix(cfg.kafka.transactionalIdPrefix)
        .build();

    aggregated
        .map((MapFunction<AggregatedEvent, String>) StreamingPipeline::toJson)
        .sinkTo(kafkaSink)
        .name("kafka-sink");

    KafkaSink<String> dlqSink = KafkaSink.<String>builder()
        .setBootstrapServers(cfg.kafka.brokers)
        .setRecordSerializer(
            KafkaRecordSerializationSchema.builder()
                .setTopic(cfg.kafka.dlqTopic)
                .setValueSerializationSchema(new SimpleStringSchema())
                .build()
        )
        .setKafkaProducerConfig(KafkaSecurity.props(cfg))
        .setDeliverGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build();

    parsed.getSideOutput(dlqTag)
        .sinkTo(dlqSink)
        .name("kafka-dlq-sink");

    aggregated
        .addSink(JdbcSink.sink(
            clickhouseInsertSql(cfg.clickhouse.table),
            (JdbcStatementBuilder<AggregatedEvent>) StreamingPipeline::bindClickhouse,
            JdbcExecutionOptions.builder()
                .withBatchSize(cfg.clickhouse.batchSize)
                .withMaxRetries(cfg.clickhouse.maxRetries)
                .build(),
            new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                .withUrl(cfg.clickhouse.jdbcUrl)
                .withDriverName("com.clickhouse.jdbc.ClickHouseDriver")
                .withUsername(cfg.clickhouse.user)
                .withPassword(cfg.clickhouse.password)
                .build()
        ))
        .name("clickhouse-sink");

    env.execute("FlinkKafkaClickHousePipeline");
  }

  private static Event parseJson(String s) {
    if (s == null || s.trim().isEmpty()) return null;
    try {
      return MAPPER.readValue(s, Event.class);
    } catch (Exception e) {
      return null;
    }
  }

  private static String toJson(AggregatedEvent e) throws JsonProcessingException {
    return MAPPER.writeValueAsString(e);
  }

  private static String clickhouseInsertSql(String table) {
    return "INSERT INTO " + table + " (window_start, window_end, user_id, event_type, region, total_events, total_revenue, total_items_sold) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
  }

  private static void bindClickhouse(PreparedStatement ps, AggregatedEvent e) throws java.sql.SQLException {
    ps.setTimestamp(1, new Timestamp(e.windowStartMs));
    ps.setTimestamp(2, new Timestamp(e.windowEndMs));
    ps.setString(3, e.userId);
    ps.setString(4, e.eventType);
    ps.setString(5, e.region);
    ps.setLong(6, e.totalEvents);
    ps.setDouble(7, e.totalRevenue);
    ps.setLong(8, e.totalItemsSold);
  }

  private static final class FlattenItems implements FlatMapFunction<Event, EnrichedItemEvent> {
    @Override
    public void flatMap(Event e, Collector<EnrichedItemEvent> out) {
      List<Item> items = e.items;
      if (items == null || items.isEmpty()) {
        out.collect(new EnrichedItemEvent(e.user_id, e.event_type, e.region, e.event_time_ms, 0, 0.0));
        return;
      }
      for (Item it : items) {
        if (it == null) continue;
        out.collect(new EnrichedItemEvent(
            e.user_id,
            e.event_type,
            e.region,
            e.event_time_ms,
            it.quantity,
            it.price
        ));
      }
    }
  }

  private static final class WindowAgg extends ProcessWindowFunction<EnrichedItemEvent, AggregatedEvent, String, TimeWindow> {
    @Override
    public void process(String key, Context ctx, Iterable<EnrichedItemEvent> elements, Collector<AggregatedEvent> out) {
      long totalEvents = 0;
      long totalItems = 0;
      double totalRevenue = 0.0;

      String userId = null;
      String eventType = null;
      String region = null;

      for (EnrichedItemEvent e : elements) {
        totalEvents += 1;
        totalItems += e.quantity;
        totalRevenue += (e.quantity * e.price);
        if (userId == null) userId = e.userId;
        if (eventType == null) eventType = e.eventType;
        if (region == null) region = e.region;
      }

      out.collect(new AggregatedEvent(
          ctx.window().getStart(),
          ctx.window().getEnd(),
          userId,
          eventType,
          region,
          totalEvents,
          totalRevenue,
          totalItems
      ));
    }
  }

  private static final class KafkaSecurity {
    private KafkaSecurity() {}

    static Properties props(PipelineConfig cfg) {
      Properties p = new Properties();
      p.put("security.protocol", cfg.kafka.securityProtocol);
      p.put("sasl.mechanism", cfg.kafka.saslMechanism);
      p.put("sasl.jaas.config", cfg.kafka.jaasConfig);
      return p;
    }
  }

  private static final class ParseAndValidate extends ProcessFunction<String, Event> {
    private final OutputTag<String> dlqTag;

    private ParseAndValidate(OutputTag<String> dlqTag) {
      this.dlqTag = dlqTag;
    }

    @Override
    public void processElement(String value, Context ctx, Collector<Event> out) {
      Event e = parseJson(value);
      if (RecordFilter.isValid(e)) {
        out.collect(e);
      } else {
        if (value != null && !value.trim().isEmpty()) {
          ctx.output(dlqTag, value);
        }
      }
    }
  }
}

