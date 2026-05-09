/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package testCh7SparkSql

/**
 *
 * @author sonikagautami
 * @date May 14, 2017
 */
class Notes {

/***  
SparkSql = Spark Library -> runs on Spark

Api for processing Structured Data -> database, NoSql, Parquest, Orc, Csv, Json, Xml, Avro & others.
  data stored in a file, a NoSQL datastore, or a database.
  
  A file can be on HDFS, S3, or local file system. 
  The file formats supported by Spark SQL include CSV, JSON, Parquet, ORC, and Avro.
  
  relational databases and NoSQL datastores. 
  The relational databases supported by Spark SQL include PostgreSQL, MySQL, H2, Oracle, DB2, MS SQL Server,
   and other databases that provide JDBC connectivity.

Sql/HiveQl -> it internally uses spark core api to execute queries.
  SQL (SqlContext), HiveQL(HiveContext) and language integrated queries(DataFrame) ->
  Spark translates queries written using any of these interfaces into Spark core API calls.


Hive support:
  Spark suports HiveQL
  It can also access to hive metastore, SerDes, UDFs

******
Note that Hive is not required to use Spark SQL.
 You can use Spark SQL with or without Hive.
 It has a built-in HiveQL parser. 
 In addition, if you do not have an existing Hive metastore, Spark SQL creates one.   
******


******
Spark Performace:
******
* Reduced disk IO (i.e spark can skip reading non-required partitions/rows/columns.)
* Partitioning (proven technique for improving read performance) 
* Columnar Storage (i.e parquet Reading only the columns that are used in query.)
* In-memory Columnar Caching : (caches in columnar format with compressed.)
    When an application caches data in memory using Spark SQL, it caches only the required columns.
    Spark SQL compresses the cached columns to minimize memory usage and JVM garbage collection pressure.
    Use of columnar format for caching allows Spark SQL to apply efficient compression techniques
* Skip Rows (by using statical information)    
    i.e Spark uses the min/max values stored in ORC/Parquet formats.
* Predicate Pushdown 
    if app reads data & then apply some filtering  then, 
      -> SparkSql will push the filtering opertaion to database.
      -> Spark asks database to natively execute the filtering operation
              (As database mostly have indexing, applying filtering natively is faster than the applying at application layer.)
* Query Optimization
    SparkSql optimizes a query before executing
    Catalyst -> Query Optimizer
      Analysis
      Logical Optimization Plan
      Physcial Plan
      Code Generation

*******   
SparkSql -> As Data Virtualization System -> for integrating heterogenous data sources.
    i.e joining parquet file with postgres table.

******   
*/  
}
