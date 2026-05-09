/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */

package testPartition

/**
 *
 * @author sonikagautami
 * @date May 30, 2017
 */
import org.apache.spark.SparkConf

object Main extends App {
  val conf = new SparkConf()
  
  new CustomPartition(conf)
}
