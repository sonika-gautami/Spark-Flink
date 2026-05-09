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

object Main extends App {
  
  var conf = new SparkConf
  conf.setMaster("")
  .setAppName("testCh7SparkSql")
  .setJars(Array(""))
  
  var job = new SparkSqlContext(conf)
  
  var job2 = new SparkSqlDataFrameOps(conf)
  
  var job3 = new SparkSqlDF_Read(conf)
  
  var job4 = new SparkSqlDF_Write(conf)
  
}
