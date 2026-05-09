/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package testCh7SparkSql

/**
 *
 * @author sonikagautami
 * @date May 23, 2017
 */
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.hive.HiveContext
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.types._

class SparkSqlDataFrameOps(conf: SparkConf) {
  val sc = new SparkContext(conf)
  val sqlContext = new SQLContext(sc)
  val hiveContext = new HiveContext(sc)

  import sqlContext._
  import hiveContext._
  import hiveContext.implicits._

  import org.apache.spark.sql._

  //create DataFrames used for examples:
  //Method1
  case class Customer(id: Int, name: String, age: Int, gender: String)
  val custDF = sc.parallelize(List(
    Customer(1, "Abc", 20, "F"),
    Customer(2, "Def", 21, "M"),
    Customer(3, "Ghi", 26, "F"),
    Customer(4, "Jkl", 29, "M"),
    Customer(5, "Mno", 31, "F")
  )).toDF
  //custDF: org.apache.spark.sql.DataFrame = [id: int, name: string ... 2 more fields]

  //Method2
  val schemaProd = StructType(List(
    StructField("pid", IntegerType, false),
    StructField("name", StringType, false),
    StructField("price", DoubleType, false),
    StructField("cost", DoubleType, false)
  ))
  //schemaProd: org.apache.spark.sql.types.StructType = StructType(StructField(pid,IntegerType,false), StructField(name,StringType,false), StructField(price,DoubleType,false), StructField(cost,DoubleType,false))
  val rowRdd = sc.parallelize(List(
    Row(1, "iPhone 7s", 800, 600),
    Row(2, "Samsung Galaxy s7", 600, 500),
    Row(3, "Samsung Galaxy s6", 500, 400),
    Row(4, "Macbook", 1200, 900),
    Row(5, "Dell", 500, 400),
    Row(5, "HP", 700, 500)
  ))
  val prodDF = hiveContext.createDataFrame(rowRdd, schemaProd)
  //prodDF: org.apache.spark.sql.DataFrame = [pid: int, name: string ... 2 more fields]

  case class Home(city: String, size: Int, lotSize: Int, bedrooms: Int, bathrooms: Int, priceInM: Int)
  val revDF = sc.parallelize(List(
    Home("Surat", 1500, 4000, 3, 2, 6),
    Home("Surat", 2000, 6000, 4, 3, 10),
    Home("Ahmedabad", 3000, 6500, 4, 3, 11),
    Home("Ahmedabad", 1700, 5000, 3, 2, 7),
    Home("Vadodara", 2500, 6000, 4, 3, 7),
    Home("Vadodara", 1500, 5000, 3, 2, 4)
  )).toDF
  //revDF: org.apache.spark.sql.DataFrame = [city: string, size: int ... 4 more fields]

  /*************************************************************/
  /*** BASIC Operations with DataFrame Api ****/
  /*************************************************************/
  /* cache
   * (scan & store only required columns) 
   * stores the DataFrame in memory in compressed colummar format
   * SparkSql automatically selects compression codec for each column based on data statics.
   */
  revDF.cache
  //res8: revDF.type = [city: string, size: int ... 4 more fields]

  //Generic version of cache.
  import org.apache.spark.storage._
  prodDF.persist(StorageLevel.MEMORY_AND_DISK_SER_2)
  //res13: prodDF.type = [pid: int, name: string ... 2 more fields]

  /* Caching tuned by
   * sparkConf of SqlContext/HiveContext
   * 
   * spark.sql.inMemoryColumnarStorage.compressed  : default = true
   * spark.sql.inMemoryColumnarStorage.batchSize   : default = 10,000
   */
  hiveContext.setConf("spark.sql.inMemoryColumnarStorage.compressed", "true")
  hiveContext.setConf("spark.sql.inMemoryColumnarStorage.batchSize", "10000")

  //returns Array[Column Names]
  revDF.columns
  //res9: Array[String] = Array(city, size, lotSize, bedrooms, bathrooms, priceInM)

  //returns Array[ (ColumnName, DataType) ]
  revDF.dtypes
  //res10: Array[(String, String)] = Array((city,StringType), (size,IntegerType), (lotSize,IntegerType), (bedrooms,IntegerType), (bathrooms,IntegerType), (priceInM,IntegerType))

  //Physical Plan of DataFrame
  revDF.explain
  /*
     == Physical Plan ==
    InMemoryTableScan [city#66, size#67, lotSize#68, bedrooms#69, bathrooms#70, priceInM#71]
    :  +- InMemoryRelation [city#66, size#67, lotSize#68, bedrooms#69, bathrooms#70, priceInM#71], true, 10000, StorageLevel(disk, memory, deserialized, 1 replicas)
    :     :  +- Scan ExistingRDD[city#66,size#67,lotSize#68,bedrooms#69,bathrooms#70,priceInM#71]
    */

  prodDF.explain
  /*
    == Physical Plan ==
    InMemoryTableScan [pid#51, name#52, price#53, cost#54]
    :  +- InMemoryRelation [pid#51, name#52, price#53, cost#54], true, 10000, StorageLevel(disk, memory, 2 replicas)
    :     :  +- Scan ExistingRDD[pid#51,name#52,price#53,cost#54]
    */

  //Physical Plan + Logical Plan
  revDF.explain(true)
  /*    
      == Parsed Logical Plan ==
      LogicalRDD [city#66, size#67, lotSize#68, bedrooms#69, bathrooms#70, priceInM#71]

      == Analyzed Logical Plan ==
      city: string, size: int, lotSize: int, bedrooms: int, bathrooms: int, priceInM: int
      LogicalRDD [city#66, size#67, lotSize#68, bedrooms#69, bathrooms#70, priceInM#71]

      == Optimized Logical Plan ==
      InMemoryRelation [city#66, size#67, lotSize#68, bedrooms#69, bathrooms#70, priceInM#71], true, 10000, StorageLevel(disk, memory, deserialized, 1 replicas)
      :  +- Scan ExistingRDD[city#66,size#67,lotSize#68,bedrooms#69,bathrooms#70,priceInM#71]

      == Physical Plan ==
      InMemoryTableScan [city#66, size#67, lotSize#68, bedrooms#69, bathrooms#70, priceInM#71]
      :  +- InMemoryRelation [city#66, size#67, lotSize#68, bedrooms#69, bathrooms#70, priceInM#71], true, 10000, StorageLevel(disk, memory, deserialized, 1 replicas)
      :     :  +- Scan ExistingRDD[city#66,size#67,lotSize#68,bedrooms#69,bathrooms#70,priceInM#71]
      */

  //print schema in tree format
  revDF.printSchema
  /*  
    root
     |-- city: string (nullable = true)
     |-- size: integer (nullable = false)
     |-- lotSize: integer (nullable = false)
     |-- bedrooms: integer (nullable = false)
     |-- bathrooms: integer (nullable = false)
     |-- priceInM: integer (nullable = false)
    */

  //Register As Temp Table
  revDF.registerTempTable("revenueTempTb")

  hiveContext.sql("select city from revenueTempTb")
  //res18: org.apache.spark.sql.DataFrame = [city: string]

  //toDF : to rename columns.
  hiveContext.sql("select city from revenueTempTb").toDF("cityAsColumn")
  //res19: org.apache.spark.sql.DataFrame = [cityAsColumn: string]

  /*************************************************************/
  /*** Language Integrated Query Methods with DataFrame Api ****/
  /*************************************************************/
  //Column
  //Returns the org.apache.spark.sql.Column
  revDF.apply("priceInM")
  revDF("priceInM")
  //res20: org.apache.spark.sql.Column = priceInM
  //res21: org.apache.spark.sql.Column = priceInM

  //org.apache.spark.sql.Column : used mostly as input to DataFrame methods.
  import org.apache.spark.sql.functions._
  revDF.agg(max("priceInM"))
  revDF.agg(max($"priceInM"))
  revDF.agg(max(revDF.apply("priceInM")))
  revDF.agg(max(revDF("priceInM")))
  //res30: org.apache.spark.sql.DataFrame = [max(priceInM): int]
  //res31: org.apache.spark.sql.DataFrame = [max(priceInM): int]
  //res32: org.apache.spark.sql.DataFrame = [max(priceInM): int]
  //res33: org.apache.spark.sql.DataFrame = [max(priceInM): int]

  revDF.agg(max($"priceInM")).show
  /*  
    +-------------+                                                                 
    |max(priceInM)|
    +-------------+
    |           11|
    +-------------+
    */

  //agg
  //performs specified aggregations on org.apache.spark.sql.Column
  /* All supported functions list:
   * https://spark.apache.org/docs/2.0.2/api/java/org/apache/spark/sql/functions.html
   */
  import org.apache.spark.sql.functions._
  revDF.agg(max($"priceInM"), min($"priceInM"), count($"*"), sum($"priceInM")).show
  /*  
    +-------------+-------------+--------+-------------+
    |max(priceInM)|min(priceInM)|count(1)|sum(priceInM)|
    +-------------+-------------+--------+-------------+
    |           11|            4|       6|           45|
    +-------------+-------------+--------+-------------+
    */

  revDF.agg(max($"priceInM"), min($"priceInM"), count($"*"), sum($"priceInM")).toDF("max", "min", "count", "sum").show
  /*
    +---+---+-----+---+
    |max|min|count|sum|
    +---+---+-----+---+
    | 11|  4|    6| 45|
    +---+---+-----+---+
    */

  revDF.agg(unix_timestamp, mean($"priceInM").as("mean")).show
  /*   
    +--------------------------------------------------------+----+
    |unix_timestamp(current_timestamp(), yyyy-MM-dd HH:mm:ss)|mean|
    +--------------------------------------------------------+----+
    |                                              1496090409| 7.5|
    +--------------------------------------------------------+----+
    */

  //groupBy(columns by which to group).agg(/agg~funct)(columns on which applying the aggregations)
  revDF.groupBy("city").avg("priceInM").show
  /*
 +---------+-------------+
|     city|avg(priceInM)|
+---------+-------------+
| Vadodara|          5.5|
|Ahmedabad|          9.0|
|    Surat|          8.0|
+---------+-------------+
 */

  //cube multi-level aggregations
  revDF.cube($"city", $"bedrooms").sum("priceInM")
  revDF.cube($"city").sum("priceInM").show
  /*  
    +---------+-------------+
    |     city|sum(priceInM)|
    +---------+-------------+
    |     null|           45|
    | Vadodara|           11|
    |    Surat|           16|
    |Ahmedabad|           18|
    +---------+-------------+
  */

  //rollup
  //subaggregations along a hierarchical dimension
  revDF.rollup($"bedrooms", $"bathrooms").sum("priceInM")
  /*
revDF.rollup($"bedrooms", $"bathrooms").sum("priceInM").show
+--------+---------+-------------+                                              
|bedrooms|bathrooms|sum(priceInM)|
+--------+---------+-------------+
|       3|     null|           17|
|    null|     null|           45|
|       3|        2|           17|
|       4|        3|           28|
|       4|     null|           28|
+--------+---------+-------------+
    */

  //only unique values
  revDF.select($"city").distinct
  /*
    +---------+
    |     city|
    +---------+
    | Vadodara|
    |Ahmedabad|
    |    Surat|
    +---------+
 */

  revDF.filter("city != 'Surat'").show
  /*   
+---------+----+-------+--------+---------+--------+
|     city|size|lotSize|bedrooms|bathrooms|priceInM|
+---------+----+-------+--------+---------+--------+
|Ahmedabad|3000|   6500|       4|        3|      11|
|Ahmedabad|1700|   5000|       3|        2|       7|
| Vadodara|2500|   6000|       4|        3|       7|
| Vadodara|1500|   5000|       3|        2|       4|
+---------+----+-------+--------+---------+--------+
*/

  revDF.filter("city != 'Surat' AND size > 2000").show
  /*
+---------+----+-------+--------+---------+--------+
|     city|size|lotSize|bedrooms|bathrooms|priceInM|
+---------+----+-------+--------+---------+--------+
|Ahmedabad|3000|   6500|       4|        3|      11|
| Vadodara|2500|   6000|       4|        3|       7|
+---------+----+-------+--------+---------+--------+
*/

  //explode
  // Generate zero or more rows from a column using given function 
  // explode(InputCol, OutputCol, function)
  revDF.explode[Int, Long]("priceInM", "price")({ e: Int => List(e * 1000000l) }).show
  /*warning: there was one deprecation warning; re-run with -deprecation for details
+---------+----+-------+--------+---------+--------+--------+
|     city|size|lotSize|bedrooms|bathrooms|priceInM|   price|
+---------+----+-------+--------+---------+--------+--------+
|    Surat|1500|   4000|       3|        2|       6| 6000000|
|    Surat|2000|   6000|       4|        3|      10|10000000|
|Ahmedabad|3000|   6500|       4|        3|      11|11000000|
|Ahmedabad|1700|   5000|       3|        2|       7| 7000000|
| Vadodara|2500|   6000|       4|        3|       7| 7000000|
| Vadodara|1500|   5000|       3|        2|       4| 4000000|
+---------+----+-------+--------+---------+--------+--------+
*/

  //intersect : common to both
  revDF.filter("city = 'Surat'").intersect(revDF)
  /*
 revDF.filter("city = 'Surat'").intersect(revDF).show
+-----+----+-------+--------+---------+--------+                                
| city|size|lotSize|bedrooms|bathrooms|priceInM|
+-----+----+-------+--------+---------+--------+
|Surat|1500|   4000|       3|        2|       6|
|Surat|2000|   6000|       4|        3|      10|
+-----+----+-------+--------+---------+--------+
 */

  case class CustomerCity(cid: Int, city: String)
  val custCDF = sc.parallelize(List(
    CustomerCity(1, "Surat"),
    CustomerCity(2, "Anand"),
    CustomerCity(3, "Vadodara"),
    CustomerCity(4, "Ahmedabad"),
    CustomerCity(6, "Ahmedabad")
  )).toDF

  //join
  custDF.join(custCDF, $"id" === $"cid", "inner")
  /*
+---+----+---+------+---+---------+
| id|name|age|gender|cid|     city|
+---+----+---+------+---+---------+
|  1| Abc| 20|     F|  1|    Surat|
|  3| Ghi| 26|     F|  3| Vadodara|
|  4| Jkl| 29|     M|  4|Ahmedabad|
|  2| Def| 21|     M|  2|    Anand|
+---+----+---+------+---+---------+
 */

  custDF.join(custCDF, $"id" === $"cid", "left_outer")
  /*
 +---+----+---+------+----+---------+
| id|name|age|gender| cid|     city|
+---+----+---+------+----+---------+
|  1| Abc| 20|     F|   1|    Surat|
|  3| Ghi| 26|     F|   3| Vadodara|
|  5| Mno| 31|     F|null|     null|
|  4| Jkl| 29|     M|   4|Ahmedabad|
|  2| Def| 21|     M|   2|    Anand|
+---+----+---+------+----+---------+
 */

  custDF.join(custCDF, $"id" === $"cid", "right_outer")
  /*
 +----+----+----+------+---+---------+
|  id|name| age|gender|cid|     city|
+----+----+----+------+---+---------+
|   1| Abc|  20|     F|  1|    Surat|
|null|null|null|  null|  6|Ahmedabad|
|   3| Ghi|  26|     F|  3| Vadodara|
|   4| Jkl|  29|     M|  4|Ahmedabad|
|   2| Def|  21|     M|  2|    Anand|
+----+----+----+------+---+---------+
 */

  custDF.join(custCDF, $"id" === $"cid", "outer")
  /*
 +----+----+----+------+----+---------+
|  id|name| age|gender| cid|     city|
+----+----+----+------+----+---------+
|   1| Abc|  20|     F|   1|    Surat|
|null|null|null|  null|   6|Ahmedabad|
|   3| Ghi|  26|     F|   3| Vadodara|
|   5| Mno|  31|     F|null|     null|
|   4| Jkl|  29|     M|   4|Ahmedabad|
|   2| Def|  21|     M|   2|    Anand|
+----+----+----+------+----+---------+
 */

  custDF.limit(2).show
  /*
+---+----+---+------+
| id|name|age|gender|
+---+----+---+------+
|  1| Abc| 20|     F|
|  2| Def| 21|     M|
+---+----+---+------+
*/

  //sort/orderby

  custCDF.orderBy($"city").show
  /*
 +---+---------+
|cid|     city|
+---+---------+
|  6|Ahmedabad|
|  4|Ahmedabad|
|  2|    Anand|
|  1|    Surat|
|  3| Vadodara|
+---+---------+
 */
  custCDF.orderBy($"city".desc).show
  /*
+---+---------+
|cid|     city|
+---+---------+
|  3| Vadodara|
|  1|    Surat|
|  2|    Anand|
|  4|Ahmedabad|
|  6|Ahmedabad|
+---+---------+
   */
  custDF.sort($"gender", $"age".desc).show
  /*
+---+----+---+------+
| id|name|age|gender|
+---+----+---+------+
|  5| Mno| 31|     F|
|  3| Ghi| 26|     F|
|  1| Abc| 20|     F|
|  4| Jkl| 29|     M|
|  2| Def| 21|     M|
+---+----+---+------+
   */

  //Array of weight as input, Array[DataSet] as output
  revDF.randomSplit(Array(0.5, 0.3, 0.2)).foreach(x => x.show)
  /*  
+---------+----+-------+--------+---------+--------+
|     city|size|lotSize|bedrooms|bathrooms|priceInM|
+---------+----+-------+--------+---------+--------+
|    Surat|2000|   6000|       4|        3|      10|
|Ahmedabad|3000|   6500|       4|        3|      11|
|Ahmedabad|1700|   5000|       3|        2|       7|
+---------+----+-------+--------+---------+--------+

+--------+----+-------+--------+---------+--------+
|    city|size|lotSize|bedrooms|bathrooms|priceInM|
+--------+----+-------+--------+---------+--------+
|Vadodara|2500|   6000|       4|        3|       7|
|Vadodara|1500|   5000|       3|        2|       4|
+--------+----+-------+--------+---------+--------+

+-----+----+-------+--------+---------+--------+
| city|size|lotSize|bedrooms|bathrooms|priceInM|
+-----+----+-------+--------+---------+--------+
|Surat|1500|   4000|       3|        2|       6|
+-----+----+-------+--------+---------+--------+
*/

  //Take sample rows from DataFrame
  revDF.sample(true, 0.5).show
  /*
+-----+----+-------+--------+---------+--------+
| city|size|lotSize|bedrooms|bathrooms|priceInM|
+-----+----+-------+--------+---------+--------+
|Surat|1500|   4000|       3|        2|       6|
+-----+----+-------+--------+---------+--------+
*/

  //Select specified columns
  revDF.select("size", "city")
  //res16: org.apache.spark.sql.DataFrame = [size: int, city: string]
  /*
  revDF.select("size","city").show
+----+---------+
|size|     city|
+----+---------+
|1500|    Surat|
|2000|    Surat|
|3000|Ahmedabad|
|1700|Ahmedabad|
|2500| Vadodara|
|1500| Vadodara|
+----+---------+
*/
  //select with column expressions
  revDF.select($"size" * $"lotSize", $"city")
  /*
 revDF.select($"size" * $"lotSize", $"city").show
+----------------+---------+
|(size * lotSize)|     city|
+----------------+---------+
|         6000000|    Surat|
|        12000000|    Surat|
|        19500000|Ahmedabad|
|         8500000|Ahmedabad|
|        15000000| Vadodara|
|         7500000| Vadodara|
+----------------+---------+
 */

  //select as SQL expressions as arguments
  revDF.selectExpr("city", "CASE WHEN priceInM<10 THEN 'Affordable' ELSE 'HighPriced' END as economical")
  /*  
  revDF.selectExpr("city", "CASE WHEN priceInM<10 THEN 'Affordable' ELSE 'HighPriced' END as economical").show
+---------+----------+
|     city|economical|
+---------+----------+
|    Surat|Affordable|
|    Surat|HighPriced|
|Ahmedabad|HighPriced|
|Ahmedabad|Affordable|
| Vadodara|Affordable|
| Vadodara|Affordable|
+---------+----------+
*/

  // adds a new column to Or replaces an existing column in the source DataFrame and returns a new DataFrame
  // Arg1: ColumnName, Arg2, SqlExpression for generating column value
  revDF.withColumn("total", $"bedrooms" + $"bathrooms").show
  /*   
+---------+----+-------+--------+---------+--------+-----+
|     city|size|lotSize|bedrooms|bathrooms|priceInM|total|
+---------+----+-------+--------+---------+--------+-----+
|    Surat|1500|   4000|       3|        2|       6|    5|
|    Surat|2000|   6000|       4|        3|      10|    7|
|Ahmedabad|3000|   6500|       4|        3|      11|    7|
|Ahmedabad|1700|   5000|       3|        2|       7|    5|
| Vadodara|2500|   6000|       4|        3|       7|    7|
| Vadodara|1500|   5000|       3|        2|       4|    5|
+---------+----+-------+--------+---------+--------+-----+
*/

  /*************************************************************/
  /**** RDD operations ****/
  /*************************************************************/

  //O/P : RDD[Row]
  //rdd is lazy val in DataFrame class
  val dfRdd = revDF.rdd
  //res35: org.apache.spark.rdd.RDD[org.apache.spark.sql.Row] = MapPartitionsRDD[68] at rdd at <console>:59

  revDF.schema
  //dfRdd: org.apache.spark.sql.types.StructType = StructType(StructField(city,StringType,true), StructField(size,IntegerType,false), StructField(lotSize,IntegerType,false), StructField(bedrooms,IntegerType,false), StructField(bathrooms,IntegerType,false), StructField(priceInM,IntegerType,false))

  //to extract filed from Row: Row-Obj.getTYPE(index starting from 0)
  dfRdd.foreach(x => println(x.getString(0)))

  //pattern-matching with Row
  val dfRdd2 = revDF.select("city", "priceInM").rdd
  //dfRdd2: org.apache.spark.rdd.RDD[org.apache.spark.sql.Row] = MapPartitionsRDD[72] at rdd at <console>:58

  dfRdd2.foreach(r => {
    r match {
      case Row(a: String, b: Int) => println((a, b))
    }
  })
  /*
 (Vadodara,7)
(Ahmedabad,11)
(Surat,6)
(Vadodara,4)
(Surat,10)
(Ahmedabad,7)
 */

  revDF.toJSON
  //res44: org.apache.spark.sql.Dataset[String] = [value: string]
  /*
 revDF.toJSON.foreach(s => println(s))
{"city":"Surat","size":1500,"lotSize":4000,"bedrooms":3,"bathrooms":2,"priceInM":6}
{"city":"Vadodara","size":2500,"lotSize":6000,"bedrooms":4,"bathrooms":3,"priceInM":7}
{"city":"Surat","size":2000,"lotSize":6000,"bedrooms":4,"bathrooms":3,"priceInM":10}
{"city":"Vadodara","size":1500,"lotSize":5000,"bedrooms":3,"bathrooms":2,"priceInM":4}
{"city":"Ahmedabad","size":1700,"lotSize":5000,"bedrooms":3,"bathrooms":2,"priceInM":7}
{"city":"Ahmedabad","size":3000,"lotSize":6500,"bedrooms":4,"bathrooms":3,"priceInM":11}
 */

  revDF.toJSON.collect
  //res49: Array[String] = Array({"city":"Surat","size":1500,"lotSize":4000,"bedrooms":3,"bathrooms":2,"priceInM":6}, {"city":"Surat","size":2000,"lotSize":6000,"bedrooms":4,"bathrooms":3,"priceInM":10}, {"city":"Ahmedabad","size":3000,"lotSize":6500,"bedrooms":4,"bathrooms":3,"priceInM":11}, {"city":"Ahmedabad","size":1700,"lotSize":5000,"bedrooms":3,"bathrooms":2,"priceInM":7}, {"city":"Vadodara","size":2500,"lotSize":6000,"bedrooms":4,"bathrooms":3,"priceInM":7}, {"city":"Vadodara","size":1500,"lotSize":5000,"bedrooms":3,"bathrooms":2,"priceInM":4})

  //describe fro column
  //summary statistics for numeric columns in the source DataFrame. 
  //The summary statistics includes min, max, count, mean, and standard deviation
  revDF.describe("city")
  //res52: org.apache.spark.sql.DataFrame = [summary: string, city: string]         
  /*
 revDF.describe("city").show
+-------+---------+
|summary|     city|
+-------+---------+
|  count|        6|
|   mean|     null|
| stddev|     null|
|    min|Ahmedabad|
|    max| Vadodara|
+-------+---------+
   */
  
  revDF.describe("priceInM").show
  /*   
+-------+-----------------+                                                     
|summary|         priceInM|
+-------+-----------------+
|  count|                6|
|   mean|              7.5|
| stddev|2.588435821108957|
|    min|                4|
|    max|               11|
+-------+-----------------+
*/

  revDF.limit(2)
  //res56: org.apache.spark.sql.Dataset[org.apache.spark.sql.Row] = [city: string, size: int ... 4 more fields]
  

  /*************************************************************/
  /**** Actions ****/
  /*************************************************************/

  //count no of rows
  revDF.count
  //res50: Long = 6                                                                 

  //Collect as Array[Row]
  revDF.collect
  //res51: Array[org.apache.spark.sql.Row] = Array([Surat,1500,4000,3,2,6], [Surat,2000,6000,4,3,10], [Ahmedabad,3000,6500,4,3,11], [Ahmedabad,1700,5000,3,2,7], [Vadodara,2500,6000,4,3,7], [Vadodara,1500,5000,3,2,4])

  //
  revDF.show(2)
  /*
 revDF.show(2)
+-----+----+-------+--------+---------+--------+
| city|size|lotSize|bedrooms|bathrooms|priceInM|
+-----+----+-------+--------+---------+--------+
|Surat|1500|   4000|       3|        2|       6|
|Surat|2000|   6000|       4|        3|      10|
+-----+----+-------+--------+---------+--------+
only showing top 2 rows
   */
  
  //first row of DF
  revDF.first
  //res54: org.apache.spark.sql.Row = [Surat,1500,4000,3,2,6]

  revDF.head
  //res54: org.apache.spark.sql.Row = [Surat,1500,4000,3,2,6]

  //Array[Row] upto N
  revDF.take(2)
  //res57: Array[org.apache.spark.sql.Row] = Array([Surat,1500,4000,3,2,6], [Surat,2000,6000,4,3,10])

  //java.util.List[Row] upto N
  revDF.takeAsList(2)
  //res61: java.util.List[org.apache.spark.sql.Row] = [[Surat,1500,4000,3,2,6], [Surat,2000,6000,4,3,10]]


}
