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

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql._



class SparkSqlDF_Write() {
  
  val sparkSession = SparkSession.builder
                      .appName("Spark Writer TestApp")
                      //.master("local")
                      //enableHiveSupport on factory enables hive support which is similiar to HiveContext.
                      .enableHiveSupport
                      //with Hive dynamic partitioning enabled
                      .config("hive.exec.dynamic.partition", "true")
                      .config("hive.exec.dynamic.partition.mode", "nonstrict")
                      .getOrCreate
                      
  /***********************
   * DataFrameWriter
   * *********************
   * write method ->
   *   DataFrameWriter class ->
   *    provides methods for saving the contents of a DataFrame to a data source.
   *    
   * format, partitioning, handling of existing data    
   * 
   * write to : relationla db, nosql, FileSystems
   * 
   * format:  parquet, orc, json, csv
   *
   * FS:      Hdfs, S3, localFileSystem
   * 
   * partitions:  partitionBy() method 
   *              // partiitions rows by the specified column and 
   *              // create a separate subdirectory for each unique value in the specified column.
   *              // Partitioned layout enables partition pruning during query.
   * 
   * modes:   //while writing data if destination path/table exists:
   *          default -> throw exception
   *          append  -> append to existing
   *          overwrite -> overwrite to existing
   *          ignore  -> ignore the operation
   *              
   */
  
  case class Movies(name: String, actor: String, bxcollectionInC: Int)
  
  import sparkSession.implicits._
  val df = List(
              Movies("Tubelight", "Salman Khan", 1000),
              Movies("Sultan", "Salman Khan", 700),
              Movies("Bahubali", "South", 1200),
              Movies("Bajrangi Bhaijaan", "Salman Khan", 500),
              Movies("Shivaay", "Ajay Devgan", 500),
              Movies("Ae Dil hai muskil", "Ranbir Kappor", 550),
              Movies("Raees", "Shahrukh Khan", 450),
              Movies("Dear Zindagi", "Shahrukh Khan", 350),
              Movies("Tamasha", "Ranbir Kappor", 500)
            ).toDF
            
  val df2 = List(
              Movies("Janam Samja Karo", "Salman Khan", 100),
              Movies("Judava", "Salman Khan", 150),
              Movies("PRDPY", "Salman Khan", 350),
              Movies("Roy", "Ranbir Kappor", 150)
            ).toDF
            
  val df3 = List(
              Movies("Bahubali 2", "South", 1500),
              Movies("Golmal", "Ajay Devgan", 300),
              Movies("Rajniti", "Ranbir Kappor", 350),
              Movies("Kal ho na ho", "Shahrukh Khan", 450),
              Movies("Kabhi alvida na kahena", "Shahrukh Khan", 250)
            ).toDF
            
  val df4 = List(
              Movies("Ki & Ka", "Arjun Kapoor", 300),
              Movies("Half Girlfriend", "Arjun Kapoor", 200),
              Movies("Ashhiqi2", "Aditya Roy Kappor", 450),
              Movies("Ok Jaanu", "Aditya Roy Kappor", 150),
              Movies("Fitoor", "Aditya Roy Kappor", 100)
            ).toDF
  /***********************
   * json
   * **********************/
  df.write
    .format("org.apache.spark.sql.json")
    .save("/Users/sonika/Downloads/Temp/testSpark/json2")
 df.write.json("/Users/sonika/Downloads/Temp/testSpark/json3") 
  
  /***********************
   * orc
   * **********************/
  df.write
    .format("orc")
    .save("/Users/sonika/Downloads/Temp/testSpark/orc2")
  df.write.orc("/Users/sonika/Downloads/Temp/testSpark/orc3")
  
  /***********************
   * postgress DB
   * Any jdbc compliant driver
   * **********************/
  df.write
    .option("url", "jdbc:postgresql://host:port/database?user=&password=")
    .option("dbtable", "tableName")
    .mode(org.apache.spark.sql.SaveMode.Append)
    .save()//.insertInto("tableName")
  
  val url = "jdbc:postgresql://ip:port/db?user=&pwd="
  val connectionProperties = new java.util.Properties
  connectionProperties.put("user", "")
  connectionProperties.put("password", "")
  df.write.jdbc(url, "table", connectionProperties)
  

  /***********************
   * HIVE
   * **********************/
  df.write.saveAsTable("hive-table-name") 
  df.write.insertInto("hive-table-name")
  
  sparkSession.sql(
        s"""
      |CREATE TABLE movies (
      |   name            STRING,
      |   bxcollectionInC        INT
      |) PARTITIONED BY (actor STRING)
    
    """.stripMargin
  )
  //res51: org.apache.spark.sql.DataFrame = []

  sparkSession.sql("show create table movies").collect.foreach(println)
   /*
   [CREATE TABLE `movies`(`name` string, `bxcollectioninc` int)
   PARTITIONED BY (`actor` string)
   ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
   WITH SERDEPROPERTIES (
  'serialization.format' = '1'
   )
   STORED AS
  INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'
  OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
   TBLPROPERTIES (
  'transient_lastDdlTime' = '1496862003'
   )
   ]
   */  

  df.select("name","bxcollectioninc","actor").write.insertInto("movies")
  sparkSession.read.table("movies").show
   /*
   +-----------------+---------------+-------------+
   |             name|bxcollectioninc|        actor|
   +-----------------+---------------+-------------+
   |Ae Dil hai muskil|            550|Ranbir Kappor|
   |          Tamasha|            500|Ranbir Kappor|
   |          Shivaay|            500|  Ajay Devgan|
   |        Tubelight|           1000|  Salman Khan|
   |           Sultan|            700|  Salman Khan|
   |Bajrangi Bhaijaan|            500|  Salman Khan|
   |            Raees|            450|Shahrukh Khan|
   |     Dear Zindagi|            350|Shahrukh Khan|
   |         Bahubali|           1200|        South|
   +-----------------+---------------+-------------+
   */

  df2.select("name","bxcollectioninc","actor").write.insertInto("movies")
   /*sparkSession.read.table("movies").show
   +-----------------+---------------+-------------+
   |             name|bxcollectioninc|        actor|
   +-----------------+---------------+-------------+
   |            Raees|            450|Shahrukh Khan|
   |     Dear Zindagi|            350|Shahrukh Khan|
   |         Bahubali|           1200|        South|
   |Ae Dil hai muskil|            550|Ranbir Kappor|
   |          Tamasha|            500|Ranbir Kappor|
   |              Roy|            150|Ranbir Kappor|
   |        Tubelight|           1000|  Salman Khan|
   |           Sultan|            700|  Salman Khan|
   | Janam Samja Karo|            100|  Salman Khan|
   |Bajrangi Bhaijaan|            500|  Salman Khan|
   |           Judava|            150|  Salman Khan|
   |            PRDPY|            350|  Salman Khan|
   |          Shivaay|            500|  Ajay Devgan|
   +-----------------+---------------+-------------+
   */

  df3.select("name","bxcollectioninc","actor").write.mode(SaveMode.Overwrite).insertInto("movies")
   /*sparkSession.read.table("movies").show
   +--------------------+---------------+-------------+
   |                name|bxcollectioninc|        actor|
   +--------------------+---------------+-------------+
   |              Golmal|            300|  Ajay Devgan|
   |        Kal ho na ho|            450|Shahrukh Khan|
   |Kabhi alvida na k...|            250|Shahrukh Khan|
   |             Rajniti|            350|Ranbir Kappor|
   |           Tubelight|           1000|  Salman Khan|
   |              Sultan|            700|  Salman Khan|
   |    Janam Samja Karo|            100|  Salman Khan|
   |   Bajrangi Bhaijaan|            500|  Salman Khan|
   |              Judava|            150|  Salman Khan|
   |               PRDPY|            350|  Salman Khan|
   |          Bahubali 2|           1500|        South|
   +--------------------+---------------+-------------+
 */

  df4.select("name","bxcollectioninc","actor").write.mode(SaveMode.Append).insertInto("movies")
   /*sparkSession.read.table("movies").show
   +--------------------+---------------+-----------------+
   |                name|bxcollectioninc|            actor|
   +--------------------+---------------+-----------------+
   |             Rajniti|            350|    Ranbir Kappor|
   |          Bahubali 2|           1500|            South|
   |              Golmal|            300|      Ajay Devgan|
   |             Ki & Ka|            300|     Arjun Kapoor|
   |     Half Girlfriend|            200|     Arjun Kapoor|
   |        Kal ho na ho|            450|    Shahrukh Khan|
   |Kabhi alvida na k...|            250|    Shahrukh Khan|
   |            Ashhiqi2|            450|Aditya Roy Kappor|
   |            Ok Jaanu|            150|Aditya Roy Kappor|
   |              Fitoor|            100|Aditya Roy Kappor|
   |           Tubelight|           1000|      Salman Khan|
   |              Sultan|            700|      Salman Khan|
   |    Janam Samja Karo|            100|      Salman Khan|
   |   Bajrangi Bhaijaan|            500|      Salman Khan|
   |              Judava|            150|      Salman Khan|
   |               PRDPY|            350|      Salman Khan|
   +--------------------+---------------+-----------------+ 
 */  

  df.select("name","bxcollectioninc","actor").write.insertInto("movies")
   /*sparkSession.read.table("movies").collect.foreach(println)
   [Ki & Ka,300,Arjun Kapoor]
   [Half Girlfriend,200,Arjun Kapoor]
   [Bahubali 2,1500,South]
   [Bahubali,1200,South]
   [Golmal,300,Ajay Devgan]
   [Shivaay,500,Ajay Devgan]
   [Tubelight,1000,Salman Khan]
   [Tubelight,1000,Salman Khan]
   [Sultan,700,Salman Khan]
   [Janam Samja Karo,100,Salman Khan]
   [Sultan,700,Salman Khan]
   [Bajrangi Bhaijaan,500,Salman Khan]
   [Judava,150,Salman Khan]
   [Bajrangi Bhaijaan,500,Salman Khan]
   [PRDPY,350,Salman Khan]
   [Kal ho na ho,450,Shahrukh Khan]
   [Raees,450,Shahrukh Khan]
   [Kabhi alvida na kahena,250,Shahrukh Khan]
   [Dear Zindagi,350,Shahrukh Khan]
   [Rajniti,350,Ranbir Kappor]
   [Ae Dil hai muskil,550,Ranbir Kappor]
   [Tamasha,500,Ranbir Kappor]
   [Ashhiqi2,450,Aditya Roy Kappor]
   [Ok Jaanu,150,Aditya Roy Kappor]
   [Fitoor,100,Aditya Roy Kappor]
 */  
  
  
  /***********************
   * HIVE
   * Parquet + multi-partitions keys
   * **********************/  
  sparkSession.sql(
        s"""
          |CREATE TABLE movies2 (
          |   name            STRING
          |) PARTITIONED BY (actor STRING, bxcollectionInC INT)
          | ROW FORMAT SERDE 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
          | STORED AS INPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
          | OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
          | LOCATION 'file:///Users/sonika/Downloads/Temp/testSpark/HIVE/'
    """.stripMargin
  )
  
  //default = Append Mode
   df.write.insertInto("movies2")
   sparkSession.read.table("movies2").show
   
  //default = Append Mode
   df2.write.insertInto("movies2")
   /*
   sparkSession.read.table("movies2").show
   +-----------------+-------------+---------------+
   |             name|        actor|bxcollectioninc|
   +-----------------+-------------+---------------+
   |Ae Dil hai muskil|Ranbir Kappor|            550|
   |Bajrangi Bhaijaan|  Salman Khan|            500|
   | Janam Samja Karo|  Salman Khan|            100|
   |     Dear Zindagi|Shahrukh Khan|            350|
   |        Tubelight|  Salman Khan|           1000|
   |         Bahubali|        South|           1200|
   |          Shivaay|  Ajay Devgan|            500|
   |          Tamasha|Ranbir Kappor|            500|
   |           Judava|  Salman Khan|            150|
   |           Sultan|  Salman Khan|            700|
   |            PRDPY|  Salman Khan|            350|
   |            Raees|Shahrukh Khan|            450|
   |              Roy|Ranbir Kappor|            150|
   +-----------------+-------------+---------------+ */

  //Overwrite = only overwrite existing partition and not the full table
  df3.write.mode(SaveMode.Overwrite).insertInto("movies2")
  /*
   sparkSession.read.table("movies2").show
   +--------------------+-------------+---------------+
   |                name|        actor|bxcollectioninc|
   +--------------------+-------------+---------------+
   |Kabhi alvida na k...|Shahrukh Khan|            250|
   |   Ae Dil hai muskil|Ranbir Kappor|            550|
   |   Bajrangi Bhaijaan|  Salman Khan|            500|
   |    Janam Samja Karo|  Salman Khan|            100|
   |        Dear Zindagi|Shahrukh Khan|            350|
   |        Kal ho na ho|Shahrukh Khan|            450|
   |          Bahubali 2|        South|           1500|
   |           Tubelight|  Salman Khan|           1000|
   |            Bahubali|        South|           1200|
   |             Shivaay|  Ajay Devgan|            500|
   |             Rajniti|Ranbir Kappor|            350|
   |             Tamasha|Ranbir Kappor|            500|
   |              Golmal|  Ajay Devgan|            300|
   |              Judava|  Salman Khan|            150|
   |              Sultan|  Salman Khan|            700|
   |               PRDPY|  Salman Khan|            350|
   |                 Roy|Ranbir Kappor|            150|
   +--------------------+-------------+---------------+ */

  //Ignore wont be applied instead Append will be applied.
   df4.write.mode(SaveMode.Ignore).insertInto("movies2")
   /*
   sparkSession.read.table("movies2").show(50)
   +--------------------+-----------------+---------------+
   |                name|            actor|bxcollectioninc|
   +--------------------+-----------------+---------------+
   |Kabhi alvida na k...|    Shahrukh Khan|            250|
   |   Ae Dil hai muskil|    Ranbir Kappor|            550|
   |   Bajrangi Bhaijaan|      Salman Khan|            500|
   |    Janam Samja Karo|      Salman Khan|            100|
   |     Half Girlfriend|     Arjun Kapoor|            200|
   |        Dear Zindagi|    Shahrukh Khan|            350|
   |        Kal ho na ho|    Shahrukh Khan|            450|
   |          Bahubali 2|            South|           1500|
   |           Tubelight|      Salman Khan|           1000|
   |            Ok Jaanu|Aditya Roy Kappor|            150|
   |            Ashhiqi2|Aditya Roy Kappor|            450|
   |            Bahubali|            South|           1200|
   |             Shivaay|      Ajay Devgan|            500|
   |             Ki & Ka|     Arjun Kapoor|            300|
   |             Rajniti|    Ranbir Kappor|            350|
   |             Tamasha|    Ranbir Kappor|            500|
   |              Fitoor|Aditya Roy Kappor|            100|
   |              Golmal|      Ajay Devgan|            300|
   |              Judava|      Salman Khan|            150|
   |              Sultan|      Salman Khan|            700|
   |               PRDPY|      Salman Khan|            350|
   |                 Roy|    Ranbir Kappor|            150|
   +--------------------+-----------------+---------------+
    */
   
  
  /***********************
   * Parquet 
   * **********************/  
  df.write
    .format("org.apache.spark.sql.parquet")
    .save("/Users/sonika/Downloads/Temp/testSpark/parquet2")
    
  df.write.parquet("/Users/sonika/Downloads/Temp/testSpark/parquet3")
  
  //Default write SaveMode = SaveMode.ErrorIfExists
  //So, if Given directory exits, it will throw error.
  df.write.partitionBy("actor").parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4")
  sparkSession.read.parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4")
              .rdd.zipWithIndex.sortBy(f => f._2).collect
              .foreach(x => println(s"${x._2}  ${x._1}") )
   /*
   0  [Ae Dil hai muskil,550,Ranbir Kappor]
   1  [Bajrangi Bhaijaan,500,Salman Khan]
   2  [Dear Zindagi,350,Shahrukh Khan]
   3  [Tubelight,1000,Salman Khan]
   4  [Bahubali,1200,South]
   5  [Tamasha,500,Ranbir Kappor]
   6  [Shivaay,500,Ajay Devgan]
   7  [Sultan,700,Salman Khan]
   8  [Raees,450,Shahrukh Khan]
   */
  
  //Appends the data to respective partition directory if exists else will create new partition directory.
  df2.write.partitionBy("actor")
          .mode(SaveMode.Append)
          .parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4")
  /*
   sparkSession.read.parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4").rdd.zipWithIndex.sortBy(f => f._2).collect.foreach(x => println(s"${x._2}  ${x._1}"))
   0  [Ae Dil hai muskil,550,Ranbir Kappor]
   1  [Bajrangi Bhaijaan,500,Salman Khan]
   2  [Janam Samja Karo,100,Salman Khan]
   3  [Dear Zindagi,350,Shahrukh Khan]
   4  [Tubelight,1000,Salman Khan]
   5  [Bahubali,1200,South]
   6  [Tamasha,500,Ranbir Kappor]
   7  [Shivaay,500,Ajay Devgan]
   8  [Sultan,700,Salman Khan]
   9  [Judava,150,Salman Khan]
   10  [Raees,450,Shahrukh Khan]
   11  [PRDPY,350,Salman Khan]
   12  [Roy,150,Ranbir Kappor]
   */        

  //Overwrite will overwrite to the whole GIVEN Directory, 
  // and not like only overwriting to the partition if already exists.
  //So, If GIVEN DIRECTORY exists, all partitions directories/.parquet will be deleted. 
  // & only this DF's data will remain in Directory
  df3.write.partitionBy("actor")
          .mode(SaveMode.Overwrite)
          .parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4")
  /*
   sparkSession.read.parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4").rdd.zipWithIndex.sortBy(f => f._2).collect.foreach(x => println(s"${x._2}  ${x._1}"))
   0  [Kabhi alvida na kahena,250,Shahrukh Khan]
   1  [Kal ho na ho,450,Shahrukh Khan]
   2  [Bahubali 2,1500,South]
   3  [Rajniti,350,Ranbir Kappor]
   4  [Golmal,300,Ajay Devgan]
   */
  
  df4.write.partitionBy("actor")
          .mode(SaveMode.Append)
          .parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4")
   /*
   sparkSession.read.parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4").rdd.zipWithIndex.sortBy(f => f._2).collect.foreach(x => println(s"${x._2}  ${x._1}"))
   0  [Kabhi alvida na kahena,250,Shahrukh Khan]
   1  [Half Girlfriend,200,Arjun Kapoor]
   2  [Kal ho na ho,450,Shahrukh Khan]
   3  [Bahubali 2,1500,South]
   4  [Ashhiqi2,450,Aditya Roy Kappor]
   5  [Ok Jaanu,150,Aditya Roy Kappor]
   6  [Rajniti,350,Ranbir Kappor]
   7  [Ki & Ka,300,Arjun Kapoor]
   8  [Golmal,300,Ajay Devgan]
   9  [Fitoor,100,Aditya Roy Kappor]
 */          

  //ignore will skip operation if directory exists
  //Even if data/partition of DF does not exists in the Directory,
  // Just because the GIVEN DIRECTORY exists, the write will be SKIPPED/Ignored.
  df.write.partitionBy("actor")
          .mode(SaveMode.Ignore)
          .parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4")
   /*
   sparkSession.read.parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4").rdd.zipWithIndex.sortBy(f => f._2).collect.foreach(x => println(s"${x._2}  ${x._1}"))
   0  [Kabhi alvida na kahena,250,Shahrukh Khan]
   1  [Half Girlfriend,200,Arjun Kapoor]
   2  [Kal ho na ho,450,Shahrukh Khan]
   3  [Bahubali 2,1500,South]
   4  [Ashhiqi2,450,Aditya Roy Kappor]
   5  [Ok Jaanu,150,Aditya Roy Kappor]
   6  [Rajniti,350,Ranbir Kappor]
   7  [Ki & Ka,300,Arjun Kapoor]
   8  [Golmal,300,Ajay Devgan]
   9  [Fitoor,100,Aditya Roy Kappor]
 */          
          
  
  
  
  
  /*
   ###################
   #df.write.partitionBy("actor").parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4")
   ###################
   $ ls -l parquet4/ * /
   parquet4/actor=Ajay Devgan/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  559 Jun  7 22:30 part-r-00004-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet

   parquet4/actor=Ranbir Kappor/:
   total 16
   -rw-r--r--  1 sonikagautami  staff  613 Jun  7 22:30 part-r-00005-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  559 Jun  7 22:30 part-r-00007-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet

   parquet4/actor=Salman Khan/:
   total 24
   -rw-r--r--  1 sonikagautami  staff  572 Jun  7 22:30 part-r-00000-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  554 Jun  7 22:30 part-r-00001-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  613 Jun  7 22:30 part-r-00003-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet

   parquet4/actor=Shahrukh Khan/:
   total 16
   -rw-r--r--  1 sonikagautami  staff  549 Jun  7 22:30 part-r-00006-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  588 Jun  7 22:30 part-r-00007-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet

   parquet4/actor=South/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  566 Jun  7 22:30 part-r-00002-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
 $ 

   ###################   
   #df2.write.partitionBy("actor").mode(SaveMode.Append).parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4")   
   ###################
   $ ls -l parquet4/ * /
   parquet4/actor=Ajay Devgan/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  559 Jun  7 22:30 part-r-00004-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet

   parquet4/actor=Ranbir Kappor/:
   total 24
   -rw-r--r--  1 sonikagautami  staff  613 Jun  7 22:30 part-r-00005-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  559 Jun  7 22:30 part-r-00007-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  539 Jun  7 22:32 part-r-00007-5d431cc6-47fb-4305-a2dd-837551949214.snappy.parquet

   parquet4/actor=Salman Khan/:
   total 48
   -rw-r--r--  1 sonikagautami  staff  572 Jun  7 22:30 part-r-00000-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  554 Jun  7 22:30 part-r-00001-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  608 Jun  7 22:32 part-r-00001-5d431cc6-47fb-4305-a2dd-837551949214.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  613 Jun  7 22:30 part-r-00003-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  554 Jun  7 22:32 part-r-00003-5d431cc6-47fb-4305-a2dd-837551949214.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  549 Jun  7 22:32 part-r-00005-5d431cc6-47fb-4305-a2dd-837551949214.snappy.parquet

   parquet4/actor=Shahrukh Khan/:
   total 16
   -rw-r--r--  1 sonikagautami  staff  549 Jun  7 22:30 part-r-00006-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  588 Jun  7 22:30 part-r-00007-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet

   parquet4/actor=South/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  566 Jun  7 22:30 part-r-00002-48b202c8-8ef2-41f6-a50c-e77f377cf447.snappy.parquet
 $ ls -l parquet4/ * /
   parquet4/actor=Ajay Devgan/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  554 Jun  7 22:33 part-r-00003-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=Ranbir Kappor/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  559 Jun  7 22:33 part-r-00004-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=Shahrukh Khan/:
   total 16
   -rw-r--r--  1 sonikagautami  staff  588 Jun  7 22:33 part-r-00006-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  638 Jun  7 22:33 part-r-00007-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=South/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  578 Jun  7 22:33 part-r-00001-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   ###################
   # df3.write.partitionBy("actor").mode(SaveMode.Overwrite).parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4")
   ###################   
   $ ls -l parquet4/ * /
   parquet4/actor=Aditya Roy Kappor/:
   total 24
   -rw-r--r--  1 sonikagautami  staff  566 Jun  7 22:37 part-r-00004-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  566 Jun  7 22:37 part-r-00006-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  554 Jun  7 22:37 part-r-00007-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet

   parquet4/actor=Ajay Devgan/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  554 Jun  7 22:33 part-r-00003-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=Arjun Kapoor/:
   total 16
   -rw-r--r--  1 sonikagautami  staff  559 Jun  7 22:37 part-r-00001-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  603 Jun  7 22:37 part-r-00003-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet

   parquet4/actor=Ranbir Kappor/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  559 Jun  7 22:33 part-r-00004-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=Shahrukh Khan/:
   total 16
   -rw-r--r--  1 sonikagautami  staff  588 Jun  7 22:33 part-r-00006-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  638 Jun  7 22:33 part-r-00007-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=South/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  578 Jun  7 22:33 part-r-00001-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet
 
   ###################
   #df4.write.partitionBy("actor").mode(SaveMode.Ignore).parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4")   
   ###################

   $ ls -l parquet4/ * /
   parquet4/actor=Aditya Roy Kappor/:
   total 24
   -rw-r--r--  1 sonikagautami  staff  566 Jun  7 22:37 part-r-00004-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  566 Jun  7 22:37 part-r-00006-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  554 Jun  7 22:37 part-r-00007-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet

   parquet4/actor=Ajay Devgan/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  554 Jun  7 22:33 part-r-00003-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=Arjun Kapoor/:
   total 16
   -rw-r--r--  1 sonikagautami  staff  559 Jun  7 22:37 part-r-00001-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  603 Jun  7 22:37 part-r-00003-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet

   parquet4/actor=Ranbir Kappor/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  559 Jun  7 22:33 part-r-00004-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=Shahrukh Khan/:
   total 16
   -rw-r--r--  1 sonikagautami  staff  588 Jun  7 22:33 part-r-00006-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  638 Jun  7 22:33 part-r-00007-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=South/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  578 Jun  7 22:33 part-r-00001-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   ###################
   #df.write.partitionBy("actor").mode(SaveMode.Ignore).parquet("/Users/sonika/Downloads/Temp/testSpark/parquet4")   
   ###################
  $ ls -l parquet4/ * /
   parquet4/actor=Aditya Roy Kappor/:
   total 24
   -rw-r--r--  1 sonikagautami  staff  566 Jun  7 22:37 part-r-00004-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  566 Jun  7 22:37 part-r-00006-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  554 Jun  7 22:37 part-r-00007-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet

   parquet4/actor=Ajay Devgan/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  554 Jun  7 22:33 part-r-00003-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=Arjun Kapoor/:
   total 16
   -rw-r--r--  1 sonikagautami  staff  559 Jun  7 22:37 part-r-00001-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  603 Jun  7 22:37 part-r-00003-3dcae416-981c-46d4-ad83-537c67078e1f.snappy.parquet

   parquet4/actor=Ranbir Kappor/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  559 Jun  7 22:33 part-r-00004-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=Shahrukh Khan/:
   total 16
   -rw-r--r--  1 sonikagautami  staff  588 Jun  7 22:33 part-r-00006-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet
   -rw-r--r--  1 sonikagautami  staff  638 Jun  7 22:33 part-r-00007-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet

   parquet4/actor=South/:
   total 8
   -rw-r--r--  1 sonikagautami  staff  578 Jun  7 22:33 part-r-00001-7749a39e-b8e2-421b-896e-18206239d294.snappy.parquet   
  */

}
