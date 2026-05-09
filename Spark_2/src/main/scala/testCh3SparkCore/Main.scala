/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package testCh3SparkCore

/**
 *
 * @author sonikagautami
 * @date Apr 28, 2017
 */
import org.apache.spark.SparkConf

object Main {
  val conf = new SparkConf()
  conf.setMaster("")
      .setAppName("ch3SparkCore")
      .setJars( Array("/Users/sonika/NetBeansProjects/SparkTestingBaseSample/target/SparkTestingBaseSample-1.0-SNAPSHOT-jar-with-dependencies.jar"))
  
  var job  = new SparkJob(conf)
}
