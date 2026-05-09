/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package testCh7SparkSql

/**
 *
 * @author sonikagautami
 * @date Jun 8, 2017
 */
import org.apache.spark.sql.SparkSession


class SparkSql_DF_Functions {

  val sparkSession = SparkSession.builder
    .appName("Built In Functions & UDF-UAFs")
    .master("local")
    .enableHiveSupport
    .config("hive.exec.dynamic.partition", "true")
    .config("hive.exec.dynamic.partition.mode", "nonstrict")
    .getOrCreate

  //SparkSql's built-in functions
  // Optimized for fast execution. 
  // It implements these functions with code generation techniques.
  /* Categories include: aggregate
   *                     collection
   *                     date/time
   *                     math
   *                     string
   *                     window
   *                     misc./others
   */
  import org.apache.spark.sql.functions._
  import sparkSession.implicits._

  case class Customer(id: Int, name: String, age: Int, gender: String)
  //defined class Customer

  val custDF = sparkSession.sparkContext.parallelize(List(
    Customer(1, "Abc", 20, "F"),
    Customer(2, "Def", 21, "M"),
    Customer(3, "Ghi", 26, "F"),
    Customer(4, "Jkl", 29, "M"),
    Customer(5, "Mno", 31, "F")
  )).toDF
  //custDF: org.apache.spark.sql.DataFrame = [id: int, name: string ... 2 more fields]

  //Aggregate on Column:
  /*
   * avg, mean, min, max, sum, first, last, countDistinct, sumDistinct, aproxCountDistinct
   */
  custDF.select(org.apache.spark.sql.functions.mean($"age"))
  //res0: org.apache.spark.sql.DataFrame = [avg(age): double]
  /*
   custDF.select( org.apache.spark.sql.functions.mean($"age")).show
   +--------+                                                                      
   |avg(age)|
   +--------+
   |    25.4|
   +--------+ */
  
  
  //Collection on Columns cotaining collection of elements
  /*
   * size, sort_array, array_contains, explode
   */
  
  //date-time functions on columns containing date-time values
  /*
   *** Conversion ***
   * from_unixtime, unix_timestamp, from_utc_timestamp, to_utc_timestamp
   * to_date
   *
   *** Field Extraction ***
   * year, quarter, month, 
   * weekofyear, dayofyear, weekofyear, dayofmonth
   * day, hour, minute, second 
   * 
   *** Date Arithmetic *** 
   * date_add, date_sub, datediff,
   * add_months, months_between,
   * last_day, next_day
   * 
   * current_date, current_timestamp, trunc, date_format
   * 
   *** Math *** 
   * abs, round,
   * sqrt, 
   * sin, cos, tan, 
   * log, log10,
   * ceil, floor
   * exp, pow
   * factorial, hex, hypot, shiftleft
   * 
   *** String ***
   * get_json_object,
   * concat, concat_ws
   * encode, decode, ascii, base64, unbase64, translate
   * format_number, format_string, printf
   * trim, rtrim
   * lpad, rpad
   * substring, substring_index
   * lower, upper, initcap
   * reverse, repeat
   * length, space, split
   * locate, instr, regexp_extarct, regexp_replace
   * levenshtein, soundex,
   * 
   *** Window (for analytics) ***
   * window function performs calculation accross set of rows related to current Row
   * ntile, rank, rowNumber
   * lag, lead,
   * denseRank, percentRank
   * cumeDist
   * 
   *
   * UDF (User Defined Function)
   * : performs custom computation one row at a time, returning value for each row
   *  
   * UDAF (User Defined Aggregated Function)
   * : applies custom aggregations over group of rows.
   * 
   * UDF & UDAF -> Need to register with spark-sql, after that it can be used as built-in-fucntion.
   */
  
  custDF.registerTempTable("custDF")
  
  custDF.cache
  sparkSession.sqlContext.cacheTable("custDF")
  sparkSession.sqlContext.sql("CACHE TABLE custDF")
  /*
   * All Above 3 has same maeannig = CACHE TABLE TB_NAME as sql statement.
   * NOTE:
   * When you cache, SparkSQL IMMEDIAETLY CACHES the TABLE.
   */
  
  //<=> operator does equality test that is safe for null values
  
  
  
  val seq = Array[(String,String)]( ("(?:(?:Request ID: )([0-9]{1,30}(?:\\_[0-9]{1,30}){1,4}))"," < REQ ID>") )
            .map(s => (s._1.r, s._2 ) )
  
  def applyPatterns(str : String) : String ={
    var strOp = str
    seq.foreach(t => {
        strOp = t._1.replaceAllIn(str, t._2)
      })
    strOp
  }
  
  val dfStr = sparkSession.sparkContext.parallelize(
      List("[Request ID: 17626476570400433_1131513732_55136] Tcom Services Technical Issue - Tcom Services (com.telstra.services.dao.ccab.exception.DdcDaoTechnicalException - 2505/connection with DSM lost)")
  ).toDF
  
  sparkSession.udf.register("applyPatterns", applyPatterns(_: String))
  dfStr.selectExpr("applyPatterns(value)")
  
  
  import org.apache.spark.sql._
  val rdd = sparkSession.sparkContext.parallelize(
      List(
        Row("[Request ID: 17626476570400433_1131513732_55136] Tcom Services Technical Issue - Tcom Services (com.telstra.services.dao.ccab.exception.DdcDaoTechnicalException - 2505/connection with DSM lost")
      )  
  )
  import org.apache.spark.sql.types._
  val schema = StructType(
      List(
          StructField("description", StringType, false)
      )
    )
  val df = sparkSession.sqlContext.createDataFrame(rdd, schema)
  df.rdd.map( r =>  Row(applyPatterns(r.getString(0))) )

  val applyPatternsFunc: String => String = applyPatterns(_)
  val applyPatternsUdf = udf(applyPatternsFunc)
  dfStr.select(applyPatternsUdf($"value"))
       .collect  

}
