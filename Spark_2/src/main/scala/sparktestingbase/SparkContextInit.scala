/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package sparktestingbase

/**
 *
 * @author sonikagautami
 * @date Jan 30, 2017
 */
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext

object SparkContextInit {

  def getSparkContext(): SparkContext = {
    try {
      
      val conf = new SparkConf()
        .setMaster("spark://sparknode1:7077") //Spark Master
        .setAppName("My test 1") //App Name
      conf.set("spark.cleaner.ttl", "3600")
      conf.set("spark.executor.memory", "1g") //ExecutorNode memory

      conf.setJars(Array("/Users/sonika/NetBeansProjects/SparkTestingBaseSample/target/SparkTestingBaseSample-1.0-SNAPSHOT-jar-with-dependencies.jar"))
      //Scala Driver Program's Jar.
      conf.set("spark.driver.host", "192.168.1.137") //IPAddress from which machine driver program gets executed.
      conf.set("spark.driver.port", "53411") //Port used for communication between Spark Master & Spark Driver Program
      
      conf.set("spark.executor.instances", "1" )
      conf.set("spark.default.parallelism", "1" )

      return (new SparkContext(conf))
    } catch {
      case ex: Exception => {
        ex.printStackTrace()
      }
      case error: Error => {
        error.printStackTrace()
      }
    } 
    throw new NullPointerException("Spark Context is NULL")
  }
  
  
  def getSparkContext_ForSubmit(): SparkContext = {
    try {
      val conf = new SparkConf()
        .setAppName("My test 1") //App Name
      return (new SparkContext(conf))
    } catch {
      case ex: Exception => {
        ex.printStackTrace()
      }
      case error: Error => {
        error.printStackTrace()
      }
    } 
    throw new NullPointerException("Spark Context is NULL")
  }
  
}
