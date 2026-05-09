/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package testCh3SparkCore

/**
 *
 * @author sonikagautami
 * @date May 1, 2017
 */
import org.apache.spark.SparkContext
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.storage.StorageLevel

class SparkCaching_Broad_Accu(sc: SparkContext) {
  
  val rdd = sc.parallelize( List(3,2,2,1).map( i =>  (i , i*i) ) )
  /*
rdd: org.apache.spark.rdd.RDD[(Int, Int)] = ParallelCollectionRDD[46] at parallelize at <console>:24
scala> rdd.foreach(println)
(2,4)
(1,1)
(2,4)
(3,9)
   */
  
  
  /* Caching -> storing data in memory.
   * 
   * Caching is lazy: 
   * When caching is called, spark performs all transformations upto that point & 
   *  keeps a checkpoint for that RDD.
   * Performing above only happens when first time Action is called on that RDD.
   *  
   *  Only subsequent (after 1st one) Actions will beneifit from the Action.
   *   
   *  When Caching is called,
   *   Spark keeps RDD in executor memory of Worker Node. 
   *  Worker node stores in memory for the partition of Rdd which it computes.
   */
  val rdd1 = rdd.mapValues(v => {
      println("calling..")
      v*2
  })
  rdd1.count
  rdd1.countByKey
  rdd1.cache
  rdd1.count
  rdd1.countByKey
  /*
scala> rdd1.count
calling..
calling..
calling..
calling..
res53: Long = 4

scala>   rdd1.countByKey
calling..
calling..
calling..
calling..
res54: scala.collection.Map[Int,Long] = Map(1 -> 1, 2 -> 2, 3 -> 1)

Note: Ad cache is not called, spark evaluated lineage of RDD to perform both actions   
   
scala> rdd1.cache
res55: rdd1.type = MapPartitionsRDD[60] at mapValues at <console>:26

scala>   rdd1.count
calling..
calling..
calling..
calling..
res56: Long = 4

scala>   rdd1.countByKey
res57: scala.collection.Map[Int,Long] = Map(1 -> 1, 2 -> 2, 3 -> 1)

Note: cache is called, so As 1st time Action is called, it will be cached in memory.
      So, 2nd time when action is called map tranformation is not called,
      instead rdd action performed in memory stored rdd.
   */
  
  
  
  //Generic method os cache.
  //persist without argument = cache.
  /*
  StorageLevel.MEMORY_ONLY
    In memory of executor on worker
    As java deserialized object
    If not enough space -> computed on fly when needed
   
  StorageLevel.MEMORY_ONLY_SER
    In memory of executor on worker
    As java serialized object  [less memory, but more CPU intensive to read]
  
  StorageLevel.DISK_ONLY
    In local file system of worker
    
  StorageLevel.MEMORY_AND_DISK
    Stores possible partitions in memory, remaining in local file system
   
  StorageLevel.MEMORY_AND_DISK_SER
    Stores possible partitions in memory, remaining in local file system
    As java serialized object  [less memory, but more CPU intensive to read]
   
  */
  rdd.persist(StorageLevel.MEMORY_AND_DISK)

  //Spark manages cache memory using LRU (least recently used) algorithm.
  // It removes old RDD partitions from cache memory when needed.
  //To manually Remove partitons from memory.
  rdd1.unpersist(false)
  rdd1.count
  rdd1.countByKey
/*
scala> rdd1.unpersist(false)
res58: rdd1.type = MapPartitionsRDD[60] at mapValues at <console>:26

scala>   rdd1.count
calling..
calling..
calling..
calling..
res59: Long = 4

scala>   rdd1.countByKey
calling..
calling..
calling..
calling..
res60: scala.collection.Map[Int,Long] = Map(1 -> 1, 2 -> 2, 3 -> 1)
 */  

  
  /****
   * Shared Variables:
   * 
   * By default, Spark sends all driver variables referenced by a task to each executor;
   * But,it does it for EACH STAGE.
   * [caching in execuot memory in serialized form & before running task those variables will be deserialized. ]
   * 
   * I.e if a lookup table of 100 MB is referneced by a job & job involves 10 STAGES, then
   *      same table of 100 MB will be transferred to executor nodes for 10 TIMES
   * 
   * This leads to requirement of Broadcast variable.          
   * 
   * to optimize sharing of data between driver program & executor nodes.
   * 
   * broadcast -> to executor node only once.
   *           -> On executor nodes cache it as deserialized form; read only in executor momory. 
   */
  //Broadcast:
  val msg = sc.broadcast("Hello. ")
  
  rdd.repartition(8).foreach( i => {
      println( msg.value + " ->" + i)
    })
  
  println(msg.value)
  
  /****
   * Accumulator
   * 
   * updating a Global variable in each task running on different nodes.
   * 
   * add-only variable:
   *  update in task; read in driver program.
   * 
   * Note: Only the driver program can read an accumulator’s value using it value method.] 
   * 
   * Note: 
   *  Updates to an accumulator within a transformation are not guaranteed to be performed exactly once.
   *    If a task or stage is re-executed, each task’s update will be applied more than once.
   *  In addition, the update statements are not executed until an RDD action method is called.
   */
  //Accumulator
  val acc = sc.accumulator(0, "PartitionCount")
  rdd.repartition(8).foreach( i => {
      //use add or += -> to add the variable.
      println( msg.value + " ->" + acc.add(1) )
      println( msg.value + " ->" + (acc += 1) )
    })
  //driver program
  acc.value
}
