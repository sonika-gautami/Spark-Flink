package sparktestingbase

/**
 * @author sonikagautami
 */
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.Row
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.functions._

/*
 *  
 *  sparktestingbase.WordCount <InputPath> <OutputPath>
 *  sparktestingbase.WordCount hdfs://192.168.1.53:9000/data/wordcntdata.txt hdfs://192.168.1.53:9000/data/TEST
 */

object WordCount {
  var sqlContext:SQLContext = null
  
  def main(args : Array[String]) {
    if(args.length < 2){
      println("sparktestingbase.WordCount <InputPath> <OutputPath>");
      System.exit(1)
    }
    //sqlContext = new org.apache.spark.sql.SQLContext(SparkContextInit.getSparkContext)
    sqlContext = new org.apache.spark.sql.SQLContext(SparkContextInit.getSparkContext_ForSubmit)
    
    //val dataIn = sqlContext.read.textFile("hdfs://192.168.1.53:9000/data/wordcntdata.txt")
    val dataIn = sqlContext.read.textFile( args(0) )
    val dataOut = getData(dataIn)
    dataOut.rdd.saveAsTextFile( args(1)+"/"+System.currentTimeMillis )
    
    //dataIn.rdd.map( (s:String) => (s(0), s) )
    
    //SparkContextInit.getSparkContext.textFile("hdfs://192.168.1.53:9000/data/wordcntdata.txt", 2).collect.foreach(println(_))
  }
  
  def getData(dataIn :Dataset[String]) :Dataset[Row] = {
    val sqlC = sqlContext
    import sqlC.implicits._
    dataIn.flatMap(s => s.split("\\s+")).groupBy($"value").agg( count("*") as "Count").orderBy( $"Count" desc)
  }
}
