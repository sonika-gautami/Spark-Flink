/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

import sparktestingbase.WordCount
import com.holdenkarau.spark.testing.DatasetSuiteBase
import org.scalatest.FunSuite
/**
 *
 * @author sonikagautami
 * @date Jan 31, 2017
 */

class WordCountTest extends FunSuite with DatasetSuiteBase {

  test("WordCount getData Method Test") {
    
    import sqlContext.implicits._
    val dataIn = sc.parallelize(List("abc", "abcd", "abc")).toDS

    WordCount.sqlContext = sqlContext;
    val dataOut = WordCount.getData(dataIn);
    
    //org.apache.spark.sql.Dataset[org.apache.spark.sql.Row] = [value: string, Count: bigint]
    val dataOutExpected = ( List( 
          (Tuple2("abc",2)),
          (Tuple2("abcd",1))
      )).toDF("value","Count").select("*").orderBy( $"Count" desc)

    assertDatasetEquals(dataOut, dataOutExpected)
  }
  
}
