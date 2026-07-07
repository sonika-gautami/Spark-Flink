package com.ntt.traffic

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/**
 * Maintains dim_subscriber: msisdn -> DENSE, STABLE int id, required by the
 * RoaringBitmap unique-MSISDN design.
 *
 * Algorithm (incremental):
 *   1. read existing dim_subscriber (may be empty on first run)
 *   2. find NEW msisdns from today's bronze (radius + flow attribution)
 *   3. assign new ids = max(existing id) + row_number() over deterministic order
 *   4. append
 *
 * 🚨 CONCURRENCY: id assignment must have a SINGLE writer at a time, or be
 * partitioned into disjoint id ranges. Two concurrent runs both starting from the
 * same max(id) WILL assign duplicate ids and corrupt every bitmap. Serialize this
 * job (e.g. one scheduled instance) or use a coordinated id-range allocator.
 *
 * ⚠️ DESIGN NOTE (no source — engineering reasoning): contiguous ids keep Roaring
 * containers dense/efficient. Do not hash MSISDN to an id (collisions break EXACT
 * counts); assign sequentially.
 */
object SubscriberDictionaryJob {

  def main(args: Array[String]): Unit = {
    require(args.length >= 1, "usage: SubscriberDictionaryJob <dt YYYY-MM-DD>")
    val dt = args(0)

    val spark = SparkSession.builder()
      .appName(s"subscriber-dictionary-$dt")
      .enableHiveSupport()
      .getOrCreate()

    try update(spark, dt) finally spark.stop()
  }

  def update(spark: SparkSession, dt: String): Unit = {
    import spark.implicits._

    val existing: DataFrame =
      if (spark.catalog.tableExists(Schemas.TblDimSubscriber))
        spark.table(Schemas.TblDimSubscriber)
      else
        spark.createDataFrame(spark.sparkContext.emptyRDD[org.apache.spark.sql.Row],
          org.apache.spark.sql.types.StructType(Seq(
            org.apache.spark.sql.types.StructField("msisdn", org.apache.spark.sql.types.StringType),
            org.apache.spark.sql.types.StructField("msisdn_id", org.apache.spark.sql.types.IntegerType))))

    val maxId: Int = existing.agg(coalesce(max($"msisdn_id"), lit(0)).as("m"))
      .as[Int].head()

    // candidate msisdns observed today (RADIUS is the authoritative subscriber feed)
    val seen = spark.table(Schemas.TblBronzeRadius).where($"dt" === dt)
      .select($"msisdn").where($"msisdn".isNotNull).distinct()

    val newOnes = seen.join(existing, Seq("msisdn"), "left_anti")

    val w = Window.orderBy($"msisdn") // deterministic so re-runs are stable
    val assigned = newOnes
      .withColumn("msisdn_id", (row_number().over(w) + lit(maxId)).cast("int"))

    assigned.write.format("orc").mode("append")
      .option("compression", "zstd")
      .saveAsTable(Schemas.TblDimSubscriber)
  }
}
