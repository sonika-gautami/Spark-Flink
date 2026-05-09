/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package testCh7SparkSql

/**
 *
 * @author sonikagautami
 * @date May 10, 2017
 */
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext

class SparkSqlContext(conf: SparkConf) {

  val sc = new SparkContext(conf)
  import org.apache.spark.sql.SQLContext
  val sqlContext = new SQLContext(sc)

  import org.apache.spark.sql.hive._
  val hiveContext = new HiveContext(sc)

  import sqlContext._
  import org.apache.spark.sql._

  /* HiveContext:
   *  extends SQLContext
   *  
   * Spark has HiveQL parser. (more powerful than sqlContext)
   * Hive is not a requirement for using the HiveContext, 
   *  Instead HiveContext is recommended as it provides more complete parser.
   *  
   *  
   * To integrate existing Hive tables -> add hive-site.xml file to Spark's classpath.
   * HiveContext will read Hive configuration file from hive-site.xml file.
   * -> copy the hive-site.xml file from your Hive setup to Spark’s conf directory. 
   * ->  hive.metastore.warehouse.dir -> specifies the directory where Hive stores data for managed tables.
   * ->  javax.jdo.option.ConnectionURL -> specifies how to connect to the Hive metastore server.
   *  
   * If HiveContext does not find a hive-site.xml file in the classpath,
   *  it creates the metastore_db and warehouse directories in the current directory.
   * 
   * Therefore, you could end up with multiple copies of these directories 
   * if you launch a Spark SQL application from different directories. 
   * To avoid this, it is recommended to add hive-site.xml file to Spark’s conf directory if you use HiveContext.
   * 
   * 
<configuration>
  <property>
    <name>hive.metastore.warehouse.dir</name>
    <value>/path/to/hive/warehouse</value>
    <description>
      Local or HDFS directory for storing tables.
    </description>
  </property>
  <property>
    <name>javax.jdo.option.ConnectionURL</name>
    <value>jdbc:derby:;databaseName=/path/to/hive/metastore_db;create=true</value>
    <description>
      JDBC connection URL.
    </description>
  </property>
</configuration>
   *
   *
   */

  /* DataFrame
   * a distributed collection  of rows with named columns.
   * 
   * schema aware. (structured data)
   * 
   * A DataFrame can be registered as TempTable & can be queried with Sql/HiveQL.
   */

  /* Row
   * factory methods to create Row objects.
   */
  var row1 = Row(1, "row1", "col3")
  var row2 = Row(2, "row2", "col3")
  row1.getInt(0)
  row1.getString(1)
  row1.getString(2)

  //DataFrames can be crated from 
  // 1. from DataSources
  // 2. from RDDs

  //DataFrame creation from RDDs:
  // 1. createDataFrame
  // 2. toDF method

  //toDF -> i/p: RDD[case class]  o/p: DataFrame
  //infers the schema of dataset
  case class Person(fs: String, ls: String)

  import sqlContext.implicits._

  val df = sc.parallelize(
    List(Person("abc", "xyz"), Person("def", "xyz"))
  ).toDF

  //createDataFrame
  //DataFrame from RDD[Row] & Schema
  /* Schema:
   * StructType (case class) -> Seq[StructField]
   * 
   * StructField (case class) (of column)
   *  Name, Type, Weather has null or not & metadata.
   *  
   * schema can be passed at runtime i.e via file.
   */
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
}
