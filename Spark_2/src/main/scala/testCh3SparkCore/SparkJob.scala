/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package testCh3SparkCore

/**
 *
 * @author sonikagautami
 * @date Apr 28, 2017
 */
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext

class SparkJob(sparkConf: SparkConf) {

  val sc = new SparkContext(sparkConf)

  /* RDD: Resilient Distributed Datasets
   *  immutuable
   *  Abstract class
   */

  /* Reading files:
   */
  // Factory Methods of SparkContext to crrate RDDs.
  sc.textFile("file:///Users/sonika/Downloads/segments_data.csv")
  sc.textFile("file:///Users/sonika/Downloads/segments_data.csv", 2)
  //Hdfs file:
  //sc.textFile("hdfs://namenode:9000/path/to/file-or-directory")
  //WildCard + compressed file also can be read with textFile:
  //sc.textFile("hdfs://namenode:9000/path/to/directory/*.gz")
  //org.apache.spark.rdd.RDD[String]

  //sc.sequenceFile[String,String]("")
  //sc.objectFile[String]("")

  /* Input= Directory
   * Return -> key:FileAbsolutePath, value:FileContents
   */
  sc.wholeTextFiles("/Users/sonika/Downloads/src/impala/*").foreach(println)
  sc.wholeTextFiles("/Users/sonika/Downloads/src/impala/*.txt", 2)
  //org.apache.spark.rdd.RDD[(String, String)]

  //Collection to RDD
  sc.parallelize((1 to 10).toList)
  sc.parallelize((1 to 10).toList, 2)
  //res7: org.apache.spark.rdd.RDD[Int]

  /* Tranformations:
   */

  sc.parallelize((0 to 100 by 3).toList)
    .filter(_ % 2 == 0)
    .map(i => (i, i * i))

  sc.parallelize(Array("ABC", "XYZ", "PQR", "DEF"))
    .flatMap(s => s.toCharArray)

  val rdd1 = sc.parallelize((0 to 100 by 5).toList)
  val rdd2 = sc.parallelize((0 to 100 by 3).toList)

  //passes a partition in the form of an iterator
  //Input : takes an iterator
  //returns: another iterator as output
  rdd1.repartition(8).mapPartitions(i => {
    i.map(i => i * i)
  })

  //Operations on  2 rdds
  rdd1 union rdd2
  rdd1 subtract rdd2
  rdd1 intersection rdd2

  //************
  //NOTE: distinct is a transformation method.
  (rdd1 union rdd2).distinct

  sc.parallelize((1 to 10 by 2).toList)
    .cartesian(
      sc.parallelize((1 to 10 by 5).toList)
    )

  rdd1 zip (rdd1.map(i => i * i))
  /*(rdd1 zip (rdd1.map( i => i*i ))).foreach(println)
      (10,100)
      (75,5625)
      (50,2500)
      (35,1225)
       ....
   */

  rdd1.zipWithIndex

  rdd1.groupBy(i => i % 10 == 0)
  /* rdd1.groupBy( i => i%10 == 0).foreach(println)
      (true,CompactBuffer(0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100))
      (false,CompactBuffer(5, 15, 25, 35, 45, 55, 65, 75, 85, 95))
  */

  rdd1.groupBy(i => i % 10)
  /*rdd1.groupBy(i =>  i%10).foreach(println)
      (0,CompactBuffer(0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100))
      (5,CompactBuffer(5, 15, 25, 35, 45, 55, 65, 75, 85, 95))
  */

  //Same as groupBy, but key is added to each element. => noofelements will remain same.
  rdd1.keyBy(i => i % 10).foreach(println)
  /*(0,0)
(5,5)
(0,10)
(5,15)
(0,20)
(5,65)
(0,70)
(5,75)
(0,80)
(5,85)
(5,35)
(0,40)
(5,25)
(0,30)
(0,50)
(5,55)
(0,60)
(0,90)
(5,95)
(0,100)
(5,45) */

  //sortBy
  case class Person(firstName: String, lastName: String)

  val rdd3 = sc.parallelize(List(Person("Abc", "xyz"), Person("Pqr", "xyz"), Person("Abc", "def")))
  
  //???
  rdd3.sortBy(p => p.firstName)
  rdd3.sortBy(p => p.firstName, true)
  rdd3.sortBy(p => p.firstName, false)

  //pipe
  //execute an external program in a forked process. 
  // It captures the output of the external program as a String and
  // returns an RDD of Strings.
  sc.parallelize(List(1, 2)).pipe("ls")
  var shPath = ""
  val pipeRDD = sc.parallelize(List("ToLaunchSh")) //dummy RDD to launch sh on executor node
    .pipe(shPath) //.sh will get executed on executor nodes.
    .collect().foreach(println) //This will print System.out/echo of .sh

  //randomSplit -> split the RDD -> array of RDDs -> as weight being no of elements in each splited RDDs.
  //Input -> Array of weight of splits.
  //Returns -> Array[RDD] Array of RDD 
  val rdd0 = sc.parallelize(List(3, 1, 2))
  rdd0.randomSplit(Array(0.3, 0.6)).foreach(
    rdd_ => {
      println("RDD->")
      rdd_.foreach(println)
    }
  )
  /*
RDD->
1
2
RDD->
3
   */
  
  //coalesce -> Reduce the noOfPartitions in RDD
  rdd0.coalesce(1)
  //repartition -> Increase the noOfPartiotions in RDD
  rdd0.repartition(4)
  
  //Sample:
  //Take the ratio as Input -> noOfRecords in RDD = weight*noOfRecords in Input RDD.
  rdd0.sample(true, 0.5)
  
  
  /**************
   * Key-Value Transformations:
   */
  val rddPair = sc.parallelize( (1 to 5).toList.map(i => (i,i*i)) )
  val rddPair1 = sc.parallelize( (2 to 4).toList.map(i => (i,i*i)) )
  
  //keys -> Returns RDD of keys
  rddPair.keys.foreach(println)
/*
2
1
3
4
5
 */  

  //values -> Returns RDD of values
  rddPair.values.foreach(println)
  /*
25
16
1
4
9
   */
  
  //Same as Map, but applies only on Values
  //Input f(Value => )
  rddPair.mapValues( v =>  v*v ).foreach(println)
/*
(4,256)
(5,625)
(2,16)
(3,81)
(1,1)
 */

  //join
  //InnerJoin -> common of both keys 
  //Output -> [Key, (Value1,Value2)]
  rddPair.join(rddPair1).foreach(println)
/*  
(2,(4,4))
(4,(16,16))
(3,(9,9))
*/

  //leftOuterJoin
  //All keys of Leftside rdd.
  //output -> [Key, (Value1,Option(Value2) ) ]
  rddPair.leftOuterJoin(rddPair1).foreach(println)
/*
(1,(1,None))
(3,(9,Some(9)))
(4,(16,Some(16)))
(2,(4,Some(4)))
(5,(25,None))
 */

  //rightOuterJoin
  //All keys of Rightside rdd.
  //output -> [Key, (Option(Value1), Value2 ) ]
  (rddPair rightOuterJoin rddPair1).foreach(println)
/*
(2,(Some(4),4))
(4,(Some(16),16))
(3,(Some(9),9))
 */  

  //fullOuterJoin
  //All keys of both RDDs
  //Output; [Key, (Option(Value1), Option(Value2) ) ] 
  (rddPair fullOuterJoin rddPair1).foreach(println)
/*
(1,(Some(1),None))
(5,(Some(25),None))
(2,(Some(4),Some(4)))
(4,(Some(16),Some(16)))
(3,(Some(9),Some(9)))* 
 */  

  //??
  (rddPair ++ rddPair1).sampleByKey(true, Map(2 -> 0.5, 1 -> 0.5) )
  
  
  //All keys in source RDD except those also in other RDD.
  rddPair.subtractByKey(rddPair1)
  /*
rddPair.subtractByKey(rddPair1).collect.foreach(println)
(1,1)
(5,25)
   */
  
  //unique key with values as Iterable (in case of multiple keys in RDD -> multiple values in Iterable.)
  //[Key, Iterable ]
  //NOTE: expensive operation -> may shuffle data.
  (rddPair ++ rddPair1).groupByKey.foreach( t => {
      println("t: " + t._1)
      t._2.foreach(println)
    })
/*
 (rddPair ++ rddPair1).groupByKey.collect.foreach( t => {
     |       println("t: " + t._1)
     |       t._2.foreach(println)
     |     })
t: 1
1
t: 2
4
4
t: 3
9
9
t: 4
16
16
t: 5
25
 */

  //reduceByKey
  //Perform Aggregations on Values grouped by Key
  (rddPair ++ rddPair1).reduceByKey( (v1, v2) => {
      v1 + v2
    } ).foreach(println)
/*
(1,1)
(5,25)
(3,18)
(2,8)
(4,32)
 */  
  
  
  /**************
   * Actions:
   *  return values to driver program.
   */
  
  //return -> Array
  rdd0.collect
  //res10: Array[Int] = Array(3, 1, 2)                                              

  rdd0.sum
  //res11: Double = 6.0
  //sum of all Elements in RDD

  rdd0.count
  //NoofElements in RDD.
  //res12: Long = 3                                                                 

  rdd0.mean
  //res13: Double = 2.0
  //Avg of all Elements in RDD.
  
  rdd0.stdev
  //res38: Double = 0.816496580927726

  rdd0.variance
  //res39: Double = 0.6666666666666666


  
  (rdd0 ++ rdd0).countByValue
  //Map[Value, CountOfValue in RDD]
  //res14: scala.collection.Map[Int,Long] = Map(1 -> 2, 2 -> 2, 3 -> 2)
  
  rdd0.first
  //first element in RDD
  //res15: Int = 3

  rdd0.max
  //res16: Int = 3

  rdd0.min
  //res17: Int = 1
  
  rdd0.take(2)
  //Array of first N elements
  //res18: Array[Int] = Array(3, 1)
  
  rdd0.takeOrdered(2)
  //Array of N smallest elements [sorted]
  //res19: Array[Int] = Array(1, 2)
  
  rdd0.top(2)
  //Array of N largest elements. [sorted]
  //res21: Array[Int] = Array(3, 2)

  rdd0.reduce( (i1,i2) => i1+i2 )
  //res22: Int = 6                                                                  

  //NOTE: different than scala:
  ////should specify the neutral zero value.
  //1] Apply function on each partiton in RDD 
  //2] Apply function on each resulted partition
  def foldTest(i1: Int, i2:Int) :Int = {
    println(s"i1: $i1, i2: $i2")
    i1+i2
  }
  rdd0.reduce( (i1,i2) => foldTest(i1,i2) )
/*
rdd0.reduce( (i1,i2) => foldTest(i1,i2) )
i1: 2, i2: 3
i1: 5, i2: 1
res32: Int = 6

rdd0.repartition(8).reduce( (i1,i2) => foldTest(i1,i2) )
i1: 3, i2: 1
i1: 4, i2: 2
res33: Int = 6
 */  
  
  rdd0.fold(0)( (i1,i2) => foldTest(i1,i2) )
/*
 rdd0.fold(0)( (i1,i2) => foldTest(i1,i2) )
i1: 0, i2: 2
i1: 0, i2: 1
i1: 0, i2: 3
i1: 0, i2: 0
i1: 0, i2: 0
i1: 0, i2: 0
i1: 0, i2: 0
i1: 0, i2: 2
i1: 2, i2: 0
i1: 2, i2: 3
i1: 5, i2: 1
res31: Int = 6
   
NOTE -> should specify the neutral zero value. else see results below:

 scala>   rdd0.fold(100)( (i1,i2) => foldTest(i1,i2) )
i1: 100, i2: 3
i1: 100, i2: 2
i1: 100, i2: 1
i1: 100, i2: 100
i1: 200, i2: 100
i1: 300, i2: 100
i1: 400, i2: 100
i1: 500, i2: 100
i1: 600, i2: 103
i1: 703, i2: 102
i1: 805, i2: 101
res29: Int = 906

rdd0.coalesce(1).fold(100)( (i1,i2) => foldTest(i1,i2) )
i1: 100, i2: 3
i1: 103, i2: 1
i1: 104, i2: 2
i1: 100, i2: 106
res30: Int = 206
 */  
  
  
  /**************
   * Actions on Key-Value:
   *  return values to driver program.
   */
  (rddPair ++ rddPair).countByKey
  //count of elements per Key
   //res36: scala.collection.Map[Int,Long] = Map(5 -> 2, 1 -> 2, 2 -> 2, 3 -> 2, 4 -> 2)

  (rddPair ++  rddPair1).lookup(3)
  //Input -> Key
  //Output -> Seq[All values with that key]
  //res37: Seq[Int] = WrappedArray(9, 9)

  
  /**************
   * Actions as Saving to Files
   * 
   * a directory name as an input parameter and 
   * create one file for each RDD partition in the specified directory.
   * 
   * If a task writing a partition to a file fails, Spark creates another task,
   *  which rewrites the file that was created by the failed task.
   */
  rdd0.saveAsTextFile("/Users/sonika/Downloads/Temp/File-Directory-name")
  /*
$ cd File-Directory-name/
$ ls
_SUCCESS	part-00000	part-00001	part-00002	part-00003	part-00004	part-00005	part-00006	part-00007
$ cat part-0000*
3
1
2
   */
  
  rdd0.saveAsObjectFile("/Users/sonika/Downloads/Temp/Object-Directory-name")
  /*
$ cd Object-Directory-name/
$ ls
_SUCCESS	part-00000	part-00001	part-00002	part-00003	part-00004	part-00005	part-00006	part-00007
$ cat part-0000*
SEQ!org.apache.hadoop.io.NullWritable"org.apache.hadoop.io.BytesWritable|9?G???4:?
                                                                                  ???SEQ!org.apache.hadoop.io.NullWritable"org.apache.hadoop.io.BytesWritable???߭3C-R?r?*!MSEQ!org.apache.hadoop.io.NullWritable"org.apache.hadoop.io.BytesWritableǔI(??!?I?l??#??ur[IM?`&v겥xpSEQ!org.apache.hadoop.io.NullWritable"org.apache.hadoop.io.BytesWritableI?{?yM-$?g	?M?V?SEQ!org.apache.hadoop.io.NullWritable"org.apache.hadoop.io.BytesWritable0?L,ygi׻?|?N?USEQ!org.apache.hadoop.io.NullWritable"org.apache.hadoop.io.BytesWritable????G???Mw?Yg??#??ur[IM?`&v겥xpSEQ!org.apache.hadoop.io.NullWritable"org.apache.hadoop.io.BytesWritable?????tj^??ڼ??o?SEQ!org.apache.hadoop.io.NullWritable"org.apache.hadoop.io.BytesWritablej???????s?????#??ur[IM?`&v겥xpsonikas-MacBook-Pro:Object-Directory-name sonikagautami$ 

   */
  
  rddPair.saveAsSequenceFile("/Users/sonika/Downloads/Temp/Seq-Directory-name")
  /*
$ cd Seq-Directory-name/
$ ls
_SUCCESS	part-00000	part-00001	part-00002	part-00003	part-00004	part-00005	part-00006	part-00007
$ cat part-0000*
SEQ org.apache.hadoop.io.IntWritable org.apache.hadoop.io.IntWritablew???}?~,ð?@?ej)SEQ org.apache.hadoop.io.IntWritable org.apache.hadoop.io.IntWritable????M%?e?:SEQ org.apache.hadoop.io.IntWritable org.apache.hadoop.io.IntWritablev?D?6g?)M"3|?ISEQ org.apache.hadoop.io.IntWritable org.apache.hadoop.io.IntWritable$L<?ɶ)?=(SEQ org.apache.hadoop.io.IntWritable org.apache.hadoop.io.IntWritable????6?.7kdU_x??  SEQ org.apache.hadoop.io.IntWritable org.apache.hadoop.io.IntWritable(??G???9??N?SEQ org.apache.hadoop.io.IntWritable org.apache.hadoop.io.IntWritableI?? ?????;%SEQ org.apache.hadoop.io.IntWritable org.apache.hadoop.io.IntWritable?N???8J?'?Cj??
   */
  
}
