package com.ntt.traffic

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream}

import org.apache.spark.sql.{Encoder, Encoders, SparkSession}
import org.apache.spark.sql.expressions.Aggregator
import org.apache.spark.sql.functions.udf
import org.roaringbitmap.RoaringBitmap

/**
 * RoaringBitmap-based exact, reaggregatable unique sets of dense integer ids
 * (here: msisdn_id from dim_subscriber).
 *
 * One bitmap per group satisfies THREE requirements at once:
 *   - the "list of all unique MSISDNs" (decode ids -> join dim_subscriber)
 *   - exact unique-user COUNT          (rb_cardinality)
 *   - reaggregatable rollups           (rb_merge: OR bitmaps for hourly/daily, no rescan)
 *
 * ⚠️ Requires DENSE 32-bit ids (RoaringBitmap is 32-bit). Fine for any national
 * subscriber base (< ~2.1B). Do NOT feed raw MSISDN numbers (sparse) here.
 */
object RoaringUDAF {

  // ---- (de)serialization helpers ----
  def serialize(bm: RoaringBitmap): Array[Byte] = {
    bm.runOptimize()
    val bos = new ByteArrayOutputStream(bm.serializedSizeInBytes())
    val dos = new DataOutputStream(bos)
    bm.serialize(dos)
    dos.close()
    bos.toByteArray
  }

  def deserialize(bytes: Array[Byte]): RoaringBitmap = {
    val bm = new RoaringBitmap()
    if (bytes != null && bytes.nonEmpty) {
      bm.deserialize(new DataInputStream(new ByteArrayInputStream(bytes)))
    }
    bm
  }

  // ---- Aggregator: build a bitmap from a column of Int ids ----
  object Build extends Aggregator[Int, RoaringBitmap, Array[Byte]] {
    def zero: RoaringBitmap = new RoaringBitmap()
    def reduce(buf: RoaringBitmap, id: Int): RoaringBitmap = { buf.add(id); buf }
    def merge(a: RoaringBitmap, b: RoaringBitmap): RoaringBitmap = { a.or(b); a }
    def finish(buf: RoaringBitmap): Array[Byte] = serialize(buf)
    def bufferEncoder: Encoder[RoaringBitmap] = Encoders.kryo[RoaringBitmap]
    def outputEncoder: Encoder[Array[Byte]]   = Encoders.BINARY
  }

  // ---- Aggregator: merge serialized bitmaps (rollup 10min -> hourly -> daily) ----
  object Merge extends Aggregator[Array[Byte], RoaringBitmap, Array[Byte]] {
    def zero: RoaringBitmap = new RoaringBitmap()
    def reduce(buf: RoaringBitmap, bytes: Array[Byte]): RoaringBitmap = { buf.or(deserialize(bytes)); buf }
    def merge(a: RoaringBitmap, b: RoaringBitmap): RoaringBitmap = { a.or(b); a }
    def finish(buf: RoaringBitmap): Array[Byte] = serialize(buf)
    def bufferEncoder: Encoder[RoaringBitmap] = Encoders.kryo[RoaringBitmap]
    def outputEncoder: Encoder[Array[Byte]]   = Encoders.BINARY
  }

  // ---- scalar UDFs over a serialized bitmap ----
  private val cardinalityUdf = udf((b: Array[Byte]) => deserialize(b).getLongCardinality)
  private val toArrayUdf     = udf((b: Array[Byte]) => deserialize(b).toArray) // Array[Int] of ids

  /** Register everything once on the SparkSession. Call at job startup. */
  def register(spark: SparkSession): Unit = {
    spark.udf.register("rb_build",       org.apache.spark.sql.functions.udaf(Build))
    spark.udf.register("rb_merge",       org.apache.spark.sql.functions.udaf(Merge))
    spark.udf.register("rb_cardinality", cardinalityUdf)
    spark.udf.register("rb_to_array",    toArrayUdf)
  }
}
