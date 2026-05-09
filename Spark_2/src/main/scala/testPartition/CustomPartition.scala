/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package testPartition

/**
 *
 * @author sonikagautami
 * @date May 30, 2017
 */
import org.apache.spark.HashPartitioner
import org.apache.spark.Partitioner
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext

class CustomPartition(conf: SparkConf) {

  val sc = new SparkContext(conf)

  val rdd = sc.textFile("/Users/sonika/NetBeansProjects/SparkTestingBaseSample/src/main/scala/testPartition/CustomPartition.scala")
  //rdd: org.apache.spark.rdd.RDD[org.apache.spark.sql.Row] = MapPartitionsRDD[58] at rdd at <console>:53

  val pairRdd = rdd.flatMap(x => x.split("\\s+"))
    .map(k => (k.length, k))
  //pairRdd: org.apache.spark.rdd.RDD[(Int, String)] = MapPartitionsRDD[3] at map at <console>:27  

  /* partitions:
   * 
   * A partition in spark is an atomic chunk of data(logical division) 
   * stored on a node in a cluster. 
   * RDDs are the collection of such partitions.
   * 
   * By default, spark creates the number of partitions equivalent to total number of cores on all executor nodes.
   * 
   *  fewer partitions then we will be under-utilizing the cluster as some resource may be in idle state,
   *   it'll also increase the memory pressure.
   *  too many partitions then it can make each partition to have the less data or no data at all,
   *   it may degrade the performance as it'll take a greater hit from network and disk I/O. 
   * 
   *  Spark can only run 1 concurrent task for every partition of the RDD
   *  , up to the maximum number of cores in the cluster.
   * 
   *  The partitioning becomes imperative if the data is key/value pair 
   *   because in the subsequent transformations on RDD, 
   *   there's a fair amount of shuffling of data across the network.
   *  If similar keys or range of keys are stored in the same partition
   *   then the shuffling can be minimized and
   *   the processing becomes substantially fast. 
   */

  //Give no of partitions in current rdd
  rdd.partitions.size
  //res50: Int = 8

  /* Partitioning of data: 
   *  by calling the partitionBy method on an RDD.
   *  
   *  By applying transformations that return RDDs with specific partitioners. 
   *  Operations on RDDs that hold to (and propagate) a partitioner are:
   *  join, leftOuterJoin, rightOuterJoin,
   *  groupByKey, reduceByKey, combineByKey, foldByKey,
   *  cogroup, groupWith,
   *  sort
   *  filter, mapValues, flatmapValues : (these 3 -> only if parent has partitioner)
   */

  /* NOTE:
   * map cause new RDD to forget the parent's partitioning 
   *  (becuase map can change the key value & modified key will have no sense on parent partitioner)
   * 
   * mapValues/flatmapValues preserves the parent partitioner (as key is not going to change.)
   * 
   * The result of partitionBy should be persisted(/cached). 
   *  else use of it will result in mulitple times repartitioning  & shuffling of data over network.
   */

  /* Spark supports two types of partitioners:
   * 1. Hash Partitioner
   *      uses java Object.hasCode method to determine partition
   *      (  partition = key.hashCode() % numPartitions )
   * 
   * 2. Range Partitioner
   *      uses Range: partitions the keys that fall within a range
   *      Pair RDDs  with keys having an ordering defined, range partitioning may be more efficient.
   *       In this, data is partitioned according to an order of keys or a set of sorted ranges of keys.
   *       So tuples with the same range appear on the same machine
   *        (as they belong to the same partition and partitions are not spanned over multiple machines).
   */

  //***************
  //HashPartitioner
  val hashPar = pairRdd.partitionBy(new HashPartitioner(4))
  //hashPar: org.apache.spark.rdd.RDD[(Int, String)] = ShuffledRDD[6] at partitionBy at <console>:30
  val hashParRes = hashPar.mapPartitionsWithIndex {
    (partition, dataI) =>
      dataI.foreach(e => println("Partition: " + partition + "  e:" + e))
      dataI
  }
  //hashParRes: org.apache.spark.rdd.RDD[(Int, String)] = MapPartitionsRDD[8] at mapPartitionsWithIndex at <console>:32

  hashParRes.foreach(println)
  /*  
    Partition: 0  e:(0,)
    Partition: 3  e:(7,license)
    Partition: 0  e:(4,this)
    Partition: 1  e:(1,*)
    Partition: 2  e:(2,To)
    Partition: 0  e:(0,)
    Partition: 3  e:(7,header,)
    */

  //***************
  //RangePartitioner
  import org.apache.spark.RangePartitioner
  //val rangePar = pairRdd.partitionBy(new RangePartitioner(4, pairRdd) )
  val rangePar = pairRdd.partitionBy(new RangePartitioner(4, pairRdd, true) )
  //rangePar: org.apache.spark.rdd.RDD[(Int, String)] = ShuffledRDD[11] at partitionBy at <console>:32

  val rangeParRes = rangePar.mapPartitionsWithIndex {
    (partition, dataIterator) => {
      dataIterator.foreach( e => println("Partition: "+ partition + " data:" + e) )
      dataIterator
    }
  }
  //rangeParRes: org.apache.spark.rdd.RDD[(Int, String)] = MapPartitionsRDD[12] at mapPartitionsWithIndex at <console>:33

  rangeParRes.foreach(println)
    /*
    Partition: 2 data:(6,change)
    Partition: 0 data:(0,)
    Partition: 2 data:(4,this)
    Partition: 3 data:(7,license)
    Partition: 1 data:(2,To)
    Partition: 2 data:(6,choose)
    Partition: 0 data:(1,*)
    Partition: 0 data:(0,)
    Partition: 2 data:(6,change)
     */

  //Custom Partitioner:
  val partitionedData0 = pairRdd.partitionBy(new CustomPartitionerImp(2))

  val partitionedData = pairRdd.partitionBy(new Partitioner {
    override def numPartitions: Int = 4

    override def getPartition(key: Any): Int = key match {
      case a: Int => a % numPartitions
      case b => (b.toString.length) % numPartitions
    }

    override def equals(other: Any): Boolean = other match {
      case otherP: Partitioner =>
        otherP.numPartitions == numPartitions
      case _ =>
        false
    }
  })
  //partitionedData: org.apache.spark.rdd.RDD[(Int, String)] = ShuffledRDD[4] at partitionBy at <console>:29

  val finalOut = partitionedData.mapPartitionsWithIndex {
    (partitionIndex, dataIterator) =>
      dataIterator.map(dataInfo => (dataInfo + " is located in  " + partitionIndex + " partition."))
  }
  //finalOut: org.apache.spark.rdd.RDD[String] = MapPartitionsRDD[5] at mapPartitionsWithIndex at <console>:31

  finalOut.foreach(println)
  /*  
    (7,license) is located in  3 partition.
    (4,this) is located in  0 partition.
    (1,*) is located in  1 partition.
    (2,To) is located in  2 partition.
    (7,header,) is located in  3 partition.
    (0,) is located in  0 partition.
    (6,change) is located in  2 partition.
    (4,this) is located in  0 partition.
    (1,*) is located in  1 partition.
    (7,License) is located in  3 partition.
    */
}

class CustomPartitionerImp(partitionSize: Int) extends Partitioner {
  override def numPartitions: Int = partitionSize

  override def getPartition(key: Any): Int = key match {
    case a: Int => a % numPartitions
    case b => (b.toString.length) % numPartitions
  }

  override def equals(other: Any): Boolean = other match {
    case otherP: CustomPartitionerImp =>
      otherP.numPartitions == numPartitions
    case _ =>
      false
  }
}