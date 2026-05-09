/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package testCh7SparkSql

/**
 *
 * @author sonikagautami
 * @date Jun 7, 2017
 */

import org.apache.spark.SparkConf
import org.apache.spark.SparkContext

class SparkSqlDF_Read(conf: SparkConf) {

  val sc = new SparkContext(conf)
  import org.apache.spark.sql.SQLContext
  val sqlContext = new SQLContext(sc)

  import org.apache.spark.sql.hive._
  val hiveContext = new HiveContext(sc)

  import sqlContext._
  import org.apache.spark.sql._
  
  
  import org.apache.spark.sql.types._
  val rddRow = sc.parallelize(List(
    Row(1, "abc", "xyz"),
    Row(2, "def", "xyz"),
    Row(3, "ghi", "xyz")
  ))
  val schema = StructType(
    List(
      StructField("Index", IntegerType, false),
      StructField("FirstName", StringType, false),
      StructField("LastName", StringType, false)
    )
  )

  val df2 = sqlContext.createDataFrame(rddRow, schema)
  //df2: org.apache.spark.sql.DataFrame = [Index: int, FirstName: string ... 1 more field]

  /* DataFrameReader
   * intrface for reading data from data source.
   * 
   * sqlContext & hiveContext has factory method -> read -> returning the DataFrameReader
   * 
   * the methods that create a DataFrame are lazy.
   */
  //Read json file
  /* Spark SQL will fail to read a JSON file with multi-line JSON objects.
   * 
   */
  df2.write.json("/Users/sonika/Downloads/Temp/testSpark/json")
  sqlContext.read.json("/Users/sonika/Downloads/Temp/testSpark/json") //Local File System
  sqlContext.read.json("hdfs://NAMENODE/PATH_TO/json") //HDFS
  sqlContext.read.json("s3a://BUCKET_NAME/FOLDER_NAME/json") //AMAZON S3
  sqlContext.read
    .format("org.apache.spark.sql.json")
    .load("/Users/sonika/Downloads/Temp/testSpark/json")
  //res13: Array[org.apache.spark.sql.Row] = Array([abc,1,xyz], [def,2,xyz], [ghi,3,xyz])      

  /* SparkSql will infer the schema of json file,
   *  It scans the entire data once to determoine the schema
   * To avoid the extra scan & speed up the DataFrame creation step, Specify the schema.
   */
  sqlContext.read.schema(schema).json("/Users/sonika/Downloads/Temp/testSpark/json")

  //Read parquet file
  df2.write.parquet("/Users/sonika/Downloads/Temp/testSpark/parquet")
  sqlContext.read
    .format("org.apache.spark.sql.parquet")
    .load("/Users/sonika/Downloads/Temp/testSpark/parquet") //"path/to/Parquet-file-or-directory"
  sqlContext.read.parquet("/Users/sonika/Downloads/Temp/testSpark/parquet").collect
  //res7: Array[org.apache.spark.sql.Row] = Array([1,abc,xyz], [2,def,xyz], [3,ghi,xyz])

  //Read ORC file
  df2.write.orc("/Users/sonika/Downloads/Temp/testSpark/orc")
  sqlContext.read.orc("/Users/sonika/Downloads/Temp/testSpark/orc")
  //res27: Array[org.apache.spark.sql.Row] = Array([2,def,xyz], [1,abc,xyz], [3,ghi,xyz])

  //Read csv file
  df2.write.csv("/Users/sonika/Downloads/Temp/testSpark/csv")
  sqlContext.read.csv("/Users/sonika/Downloads/Temp/testSpark/csv")
  //res16: Array[org.apache.spark.sql.Row] = Array([1,abc,xyz], [2,def,xyz], [3,ghi,xyz])

  //Read textFile
  //df2.write.text("/Users/sonika/Downloads/Temp/testSpark/text")
  //org.apache.spark.sql.AnalysisException: Text data source supports only a single column, and you have 3 columns.;
  df2.select("FirstName").write.text("/Users/sonika/Downloads/Temp/testSpark/text")
  sqlContext.read.text("/Users/sonika/Downloads/Temp/testSpark/text")
  //res21: Array[org.apache.spark.sql.Row] = Array([abc], [def], [ghi])

  //Read jdbc
  val jdbcDF = sqlContext.read
    .format("org.apache.spark.sql.jdbc")
    .options(Map(
      "url" -> "jdbc:postgresql://192.168.1.54:5432/azkaban_test?user=azkaban_test&password=edc$%RFV",
      "dbtable" -> "azkaban_test.properties"
    ))
    .load()
    
  //jdbc compliant database -> jdbc method [url{String}, tablename{String}, connectionPropeties{java.util.Properties} ]
  val properties  = new java.util.Properties
  properties.setProperty("user", "DB-USER_NAME")
  properties.setProperty("password", "DB-PASSWORD")
  sqlContext.read.jdbc("jdbc:postgresql://host:port/database",
                       "table-name",
                       properties)
  val predicates = Array("index > 2") //= where clause
  sqlContext.read.jdbc("jdbc:postgresql://host:port/database",
                       "table-name",
                       predicates,
                       properties)

  // create a DataFrame from a Hive table
  df2.registerTempTable("TempTb")

  //sql -> o/p: DataFrame
  sqlContext.sql("select * from TempTb")
  //res2: org.apache.spark.sql.DataFrame = [Index: int, FirstName: string ... 1 more field]

  //Two ways:
  // 1]  
  val hiveDF = hiveContext.read.table("TempTb")
  //hiveDF: Array[org.apache.spark.sql.Row] = Array([1,abc,xyz], [2,def,xyz], [3,ghi,xyz])
  
  //2]
  val hiveDF2 = hiveContext.sql("select * from TempTb")
  //hiveDF2: Array[org.apache.spark.sql.Row] = Array([1,abc,xyz], [2,def,xyz], [3,ghi,xyz])

  //Others
  sqlContext.read.textFile("")
  sqlContext.read.orc("")
  sqlContext.read.table("")
  
}
