package com.ntt.traffic

import org.roaringbitmap.RoaringBitmap
import org.scalatest.funsuite.AnyFunSuite

class RoaringUDAFTest extends AnyFunSuite {

  test("serialize/deserialize roundtrip preserves the set") {
    val bm = new RoaringBitmap()
    Seq(1, 5, 9, 1000000, 2000000000).foreach(bm.add)
    val back = RoaringUDAF.deserialize(RoaringUDAF.serialize(bm))
    assert(back.getLongCardinality == 5L)
    assert(back.contains(2000000000))
  }

  test("merge (OR) gives exact union cardinality — reaggregation works") {
    val a = new RoaringBitmap(); (1 to 100).foreach(a.add)
    val b = new RoaringBitmap(); (50 to 150).foreach(b.add)
    val merged = RoaringUDAF.deserialize(
      { val acc = RoaringUDAF.deserialize(RoaringUDAF.serialize(a)); acc.or(b); RoaringUDAF.serialize(acc) }
    )
    assert(merged.getLongCardinality == 150L) // |1..150|
  }

  test("empty bytes deserialize to empty bitmap") {
    assert(RoaringUDAF.deserialize(Array.emptyByteArray).getLongCardinality == 0L)
  }
}
