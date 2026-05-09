/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package testDbs

/**
 *
 * @author sonikagautami
 * @date Jun 1, 2017
 */
import java.sql.DriverManager
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext
import org.apache.spark.rdd.JdbcRDD
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.Row
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.hive.HiveContext
import org.apache.spark.sql.types._
import scala.collection.mutable.ListBuffer

class DB {

  { //Impala
    val jdbcDriver = "org.apache.hive.jdbc.HiveDriver"
    //properties.getProperty("impala.driver", "org.apache.hive.jdbc.HiveDriver")
    val connectionURL = "jdbc:hive2://192.168.174.72:21050/default;auth=noSasl"
    //properties.getProperty("impala.connection.url", "jdbc:hive2://192.168.174.72:21050/default;auth=noSasl")
    val dbName = "test"
    val outputTableName = "test"

    def hiveTableExists = true

    Class.forName(jdbcDriver).newInstance
    val con = DriverManager.getConnection(connectionURL)
    val stmt = con.createStatement()

    if (hiveTableExists) {
      println(s"Executing refresh for $dbName.$outputTableName.")
      val queryRefresh = s"refresh $dbName.$outputTableName"
      val rs = stmt.execute(queryRefresh)
    } else {
      println(s"$dbName.$outputTableName doesn't exists : invalidate metadata query should be executed")
      val queryInvalidate = s"invalidate metadata $dbName.$outputTableName"
      val rs = stmt.execute(queryInvalidate)
    }
    println(s"Executing compute stats for $dbName.$outputTableName.")
    val queryStats = s"COMPUTE INCREMENTAL STATS $dbName.$outputTableName"
    val rs = stmt.execute(queryStats)
    stmt.close
    con.close
  } //Impala

  var conf = new SparkConf
  val sc = new SparkContext(conf)
  val sqlContext = new SQLContext(sc)
  val hiveContext = new HiveContext(sc)

  { //hive insert: write parquet -> alter add partition
    //From Spark To insert into multiple partitions.
    hiveContext.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
    hiveContext.setConf("hive.exec.dynamic.partition", "true")

    val metastoreLocation = "/user/hive/warehouse"
    val outputDbName = "dbName"
    val outputTableName = "output.tableName"

    hiveContext.sql("create database if not exists " + outputDbName)
    hiveContext.sql("use " + outputDbName)
    val createTableQuery = createTable(outputTableName)
    hiveContext.sql(createTableQuery)

    val finalRdd: RDD[Row] = sc.textFile("hourPath").map(record => {
      val fields = record.split("\t", -1)
      val length = fields.length
      val array: Array[Any] = new Array[Any](length)
      for (i <- 0 until length) {
        if (i == 8 || i == 9)
          array(i) = fields(i).toLong
        else if (i == 15)
          array(i) = fields(i).toInt
        else
          array(i) = fields(i)
      }
      Row.fromSeq(array)
    })

    val jobStartTime = System.currentTimeMillis
    val dropQuery = "ALTER TABLE " + outputTableName + " DROP IF EXISTS PARTITION(timestamp=" + jobStartTime + ")"
    hiveContext.sql(dropQuery)

    val outputLocation = metastoreLocation + "/" + "/" + outputDbName + ".db/" + outputTableName + "/timestamp=" + jobStartTime.toString
    val fs = FileSystem.get(new Configuration())
    fs.delete(new Path(outputLocation), true)
    println(" outputLocation " + outputLocation)

    val structType = StructType(getColumnInfoList())
    hiveContext.createDataFrame(finalRdd, structType)
      .write.parquet(outputLocation)

    val addQuery = "ALTER TABLE " + outputTableName + " ADD PARTITION(timestamp=" + jobStartTime + ") LOCATION'" + outputLocation + "'"
    hiveContext.sql(addQuery)

    def createTable(tableName: String): String = {
      val nonPartitionedColumns = getColumnInfoList
      var query = "CREATE TABLE IF NOT EXISTS " + tableName + " ("
      var index: Int = 0
      val numCols: Int = nonPartitionedColumns.size
      nonPartitionedColumns.foreach(c => {
        query += " " + c.name + " " + c.dataType.simpleString
        if (index < numCols - 1) {
          query += ","
        }
        index = index + 1
      })
      query += ") PARTITIONED BY (timestamp BIGINT) "
      query += " STORED AS PARQUET"

      /* execute query */
      query
    }

    def getColumnInfoList(): ListBuffer[StructField] = {
      ListBuffer(
        new StructField("imsi", StringType),
        new StructField("msisdn", StringType),
        new StructField("apn", StringType),
        new StructField("url", StringType),
        new StructField("useragent", StringType),
        new StructField("imei", StringType),
        new StructField("host", StringType),
        new StructField("contentType", StringType),
        new StructField("upbytes", LongType),
        new StructField("downbytes", LongType),
        new StructField("destinationIp", StringType),
        new StructField("ggsnIp", StringType),
        new StructField("sgsnIp", StringType),
        new StructField("appProtocol", StringType),
        new StructField("ipProtocol", StringType),
        new StructField("bearerrattype", IntegerType),
        new StructField("location", StringType),
        new StructField("flag", StringType)
      )
    }
  } //hive

  { //hive insert
    //save data in hive 
    import hiveContext.implicits._
    import org.apache.spark.sql.SaveMode

    val outputDbName = "dbName"
    val outputTableName = "output.tableName"

    val resultDf = sc.parallelize(List("A")).toDF("timestamp")
    resultDf.write
      .partitionBy("timestamp")
      .mode(SaveMode.Append)
      .format("parquet")
      .saveAsTable(outputDbName + "." + outputTableName)
  } //hive insert

  //jdbc rdd
  import org.apache.spark.sql.jdbc._
  def getRDDForTable(sc: SparkContext, queryTemplate: String,
    lowerBound: Integer, upperBound: Integer,
    numberOfPartitions: Integer,
    dbinfo: JdbcConnectionInfo) = {

    val tableRDD = new JdbcRDD(
      sc,
      () => {
        DriverManager.getConnection(dbinfo.jdbcUrl, dbinfo.username, dbinfo.password)
      },
      queryTemplate,
      lowerBound.longValue(), upperBound.longValue(),
      numberOfPartitions
    )
  }

  import org.apache.hadoop.hbase.HBaseConfiguration
  import org.apache.hadoop.hbase.mapreduce.TableInputFormat
  import org.apache.hadoop.hbase.io.ImmutableBytesWritable
  import org.apache.hadoop.hbase.client.Result
  import org.apache.hadoop.hbase.util.Bytes
  
  def getRDDForHBaseTable(sc: SparkContext, timeout: Integer,
    hbaseZookeeper: String, hbaseZookeeperPort: String): RDD[(Int, String)] = {
    val tableName = "subscriber_campaign"
    val conf: Configuration = HBaseConfiguration.create()
    conf.setInt("timeout", timeout)
    conf.set("hbase.zookeeper.quorum", hbaseZookeeper)
    conf.set("hbase.zookeeper.property.clientPort", hbaseZookeeperPort)
    conf.set(TableInputFormat.INPUT_TABLE, tableName)

    val hBaseRDD = sc.newAPIHadoopRDD(
      conf,
      classOf[TableInputFormat],
      classOf[ImmutableBytesWritable],
      classOf[Result]
    )

    val tableRDD: RDD[(Int, String)] = hBaseRDD.map(tuple => Bytes.toString(tuple._1.get()))
      .map(key => {
        val tokens = key.split("_")
        val subscriberId = tokens(0).reverse
        val campaignId = tokens(2).toInt
        (campaignId, subscriberId)
      })
    tableRDD
  }
}
class JdbcConnectionInfo(val jdbcUrl: String, val username: String, val password: String, val jdbcDriver: String) extends Serializable
