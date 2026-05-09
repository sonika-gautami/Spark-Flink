package com.pipeline

import com.pipeline.config.Schemas
import com.pipeline.filter.RecordFilter
import com.pipeline.flatten.ArrayFlattener
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.sql.Timestamp
import java.time.Instant
import java.time.temporal.ChronoUnit

/**
 * Unit tests for pipeline transform stages.
 *
 * Uses a local Spark session (master=local[2]).
 * No Kafka, no ClickHouse — stages are pure DataFrame → DataFrame functions.
 *
 * Test strategy:
 *   - Each stage has at least one happy-path test and one edge-case/boundary test.
 *   - Window aggregation tests use a static batch DataFrame (not streaming)
 *     because Spark streaming tests require a memory source and are heavier.
 */
class PipelineStageTests extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("PipelineTests")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    spark.stop()
  }

  // ── Helpers ───────────────────────────────────────────────

  private def now: Timestamp = Timestamp.from(Instant.now())

  private def hoursAgo(h: Int): Timestamp =
    Timestamp.from(Instant.now().minus(h, ChronoUnit.HOURS))

  private def minutesAgo(m: Int): Timestamp =
    Timestamp.from(Instant.now().minus(m, ChronoUnit.MINUTES))

  private def hoursFromNow(h: Int): Timestamp =
    Timestamp.from(Instant.now().plus(h, ChronoUnit.HOURS))

  private val validUuid = "550e8400-e29b-41d4-a716-446655440000"

  /** Build a minimal valid event row. Override fields as needed in tests. */
  private def validRow(
                        eventId: String = "evt-001",
                        userId: String = validUuid,
                        eventType: String = "click",
                        eventTime: Timestamp = minutesAgo(1),
                      ): Row = Row(
    eventId, userId, eventType, eventTime,
    null, null, // items, properties
    0, 0L, null, // kafka_partition, kafka_offset, kafka_ingest_time
  )

  private val baseSchema = StructType(Seq(
    StructField("event_id", StringType, true),
    StructField("user_id", StringType, true),
    StructField("event_type", StringType, true),
    StructField("event_time", TimestampType, true),
    StructField("items", ArrayType(Schemas.itemSchema, true), true),
    StructField("properties", StringType, true),
    StructField("kafka_partition", IntegerType, true),
    StructField("kafka_offset", LongType, true),
    StructField("kafka_ingest_time", TimestampType, true),
  ))

  private def makeDF(rows: Row*): DataFrame =
    spark.createDataFrame(spark.sparkContext.parallelize(rows), baseSchema)

  // ── RecordFilter tests ────────────────────────────────────

  test("RecordFilter: valid record passes through") {
    val df = makeDF(validRow())
    RecordFilter(df).count() shouldBe 1
  }

  test("RecordFilter: null event_id is dropped") {
    val df = makeDF(validRow(eventId = null))
    RecordFilter(df).count() shouldBe 0
  }

  test("RecordFilter: null user_id is dropped") {
    val df = makeDF(validRow(userId = null))
    RecordFilter(df).count() shouldBe 0
  }

  test("RecordFilter: invalid event_type is dropped") {
    val df = makeDF(validRow(eventType = "unknown_type"))
    RecordFilter(df).count() shouldBe 0
  }

  test("RecordFilter: future event (>5s) is dropped") {
    val df = makeDF(validRow(eventTime = hoursFromNow(1)))
    RecordFilter(df).count() shouldBe 0
  }

  test("RecordFilter: event older than 2 hours is dropped") {
    val df = makeDF(validRow(eventTime = hoursAgo(3)))
    RecordFilter(df).count() shouldBe 0
  }

  test("RecordFilter: non-UUID user_id is dropped") {
    val df = makeDF(validRow(userId = "not-a-uuid"))
    RecordFilter(df).count() shouldBe 0
  }

  test("RecordFilter: all valid event types pass") {
    val validTypes = Seq("click", "purchase", "view", "add_to_cart", "remove_from_cart")
    validTypes.foreach { evtType =>
      val df = makeDF(validRow(eventType = evtType))
      withClue(s"event_type=$evtType should pass: ") {
        RecordFilter(df).count() shouldBe 1
      }
    }
  }

  // ── ArrayFlattener tests ──────────────────────────────────

  private val itemSchema = Schemas.itemSchema

  test("ArrayFlattener: row with null items produces one row with null item fields") {
    val df = makeDF(validRow())
    val result = ArrayFlattener(df)
    result.count() shouldBe 1
    val row = result.first()
    row.getAs[String]("item_id") shouldBe null
  }

  test("ArrayFlattener: array of 3 items explodes to 3 rows") {

    val items = Seq(
      Row("item-a", 2, 9.99),
      Row("item-b", 1, 4.50),
      Row("item-c", 3, 2.00),
    ).map(r => Row(r.getString(0), r.getInt(1), r.getDouble(2)))

    val row = Row(
      "evt-001", validUuid, "purchase", minutesAgo(2),
      items, null, 0, 0L, null,
    )

    val schema = baseSchema.copy(fields = baseSchema.fields.map {
      case f if f.name == "items" =>
        StructField("items", ArrayType(Schemas.itemSchema, containsNull = true), nullable = true)
      case f => f
    })

    val df = spark.createDataFrame(
      spark.sparkContext.parallelize(Seq(row)),
      schema,
    )
    val result = ArrayFlattener(df)
    result.count() shouldBe 3
  }

  test("ArrayFlattener: line_revenue is correctly computed") {

    val items = Seq(Row("item-x", 3, 5.0))
    val row = Row(
      "evt-002", validUuid, "purchase", minutesAgo(1),
      items, null, 0, 0L, null,
    )
    val schema = baseSchema.copy(fields = baseSchema.fields.map {
      case f if f.name == "items" =>
        StructField("items", ArrayType(Schemas.itemSchema, containsNull = true), nullable = true)
      case f => f
    })

    val df = spark.createDataFrame(spark.sparkContext.parallelize(Seq(row)), schema)
    val result = ArrayFlattener(df)
    result.first().getAs[Double]("line_revenue") shouldBe 15.0 +- 0.001
  }

  test("ArrayFlattener: null quantity → line_revenue is 0") {
    val items = Seq(Row("item-y", null, 5.0))
    val row = Row(
      "evt-003", validUuid, "click", minutesAgo(1),
      items, null, 0, 0L, null,
    )
    val schema = baseSchema.copy(fields = baseSchema.fields.map {
      case f if f.name == "items" =>
        StructField("items", ArrayType(Schemas.itemSchema, containsNull = true), nullable = true)
      case f => f
    })
    val df = spark.createDataFrame(spark.sparkContext.parallelize(Seq(row)), schema)
    val result = ArrayFlattener(df)
    result.first().getAs[Double]("line_revenue") shouldBe 0.0
  }
}
