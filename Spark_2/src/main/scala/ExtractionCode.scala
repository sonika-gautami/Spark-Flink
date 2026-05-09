//import org.apache.spark.SparkConf
//import org.apache.spark.SparkContext
//import org.apache.spark.mllib.regression.LabeledPoint
//import org.apache.spark.rdd.RDD
//import java.io.InputStream;
//import java.io.ByteArrayInputStream;
//import org.apache.tika.exception.TikaException;
//import org.apache.tika.metadata.Metadata;
////import org.apache.tika.parser.AutoDetectParser;
//import org.apache.tika.parser.ParseContext;
//import org.apache.tika.parser.Parser;
//import org.apache.tika.sax.BodyContentHandler;
//import org.apache.http.client.methods.HttpGet
//import org.apache.http.client.HttpClient
//import org.apache.http.impl.client.DefaultHttpClient
//import org.apache.http.HttpEntity
//import org.apache.http.HttpResponse
//import scala.concurrent.Await
//import scala.concurrent.Future
//import scala.concurrent.duration._
//import scala.concurrent.ExecutionContext.Implicits.global
//import org.apache.spark.mllib.feature.HashingTF
//import org.apache.spark.mllib.linalg.Vector
//import org.apache.spark.mllib.feature.IDF
//import org.apache.spark.mllib.tree.RandomForest
//import org.tartarus.snowball.SnowballStemmer;
//import org.tartarus.snowball.ext.englishStemmer;
//import org.apache.spark.mllib.classification.{SVMModel, SVMWithSGD}
//import org.apache.spark.mllib.classification.{LogisticRegressionWithLBFGS, LogisticRegressionModel}
//import org.apache.spark.mllib.evaluation.BinaryClassificationMetrics
//import org.apache.spark.mllib.optimization.L1Updater
//import java.net.URL
//import util.Try
//import org.apache.spark.ml.feature.NGram
//// $example off$
//import org.apache.spark.sql.SQLContext
//import org.apache.spark.{SparkConf, SparkContext}
//import com.google.common.net.InternetDomainName
//import java.net.URI
//import scala.collection.JavaConversions.asScalaBuffer
//import scala.util.matching.Regex
//import org.apache.spark.mllib.tree.model.RandomForestModel
//import org.apache.spark.mllib.util.MLUtils
//import org.apache.spark.mllib.classification.NaiveBayes
//import org.apache.http.params.BasicHttpParams;
//import org.apache.http.params.HttpConnectionParams;
//import org.apache.http.params.HttpParams;
//
///**
// * Created by prateek.jain on 20/05/16.
// */
//
//case class SplitHost(subdomain: String, domain: String, tld: String)
//
//object SplitHost {
//  val LenientURLParse = new Regex ("""^(\S+:)?//(.*@)?([^/:]+)""", "scheme", "user", "domain")
//  val IP = new Regex("""^(([0-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])\.){3}([0-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])$""")
//
//  def fromURL(url: String): SplitHost = {
//    
//    try {
//    val fullDomain = LenientURLParse findFirstMatchIn (url) map (_.group("domain")) getOrElse ("")
//    val extracted = try {
//      Some(InternetDomainName from (fullDomain))
//    }
//    catch {
//      case iex: IllegalArgumentException => None
//    }
//
//    extracted match {
//      case Some(idn) => {
//        val suffix = idn.publicSuffix
//        val subdomainAndDomain = idn.parts dropRight (suffix.parts.size)
//        val domain = subdomainAndDomain.lastOption getOrElse ("")
//        val subdomain = subdomainAndDomain.init mkString (".")
//        var suf = ""
//        for (x <- suffix.parts()) {
//          suf = suf + "." + x
//        }
//        SplitHost(subdomain, domain, suf.replaceFirst(".", ""))
//      }
//      case _ => {
//        if (isIP(fullDomain)) {
//          SplitHost("", fullDomain, "")
//        }
//        else {
//          val subdomainAndDomain = fullDomain.split(".").toList
//          val domain = subdomainAndDomain.lastOption getOrElse ("")
//          val subdomain = subdomainAndDomain.init mkString (".")
//          SplitHost(subdomain, domain, "")
//        }
//      }
//    }
//  }
//    catch{
//      case _: Throwable => return null
//    }
//  }
//
//  private def isIP(possibleIP: String) = IP.findFirstIn(possibleIP).isDefined
//}
//
//object TLDExtract extends App {
//  def splitFromArgs() {
//    val url = "http://forums.bbc.co.uk"
//    val split = SplitHost.fromURL(url)
//    println(split.productIterator mkString (" "))
//  }
//
//  splitFromArgs()
//}
//
//object Classify {
//  var categories: Map[String,Double] = Map.empty
//  var cat: Double = 0.0
//  var list:List[String] = List.empty
//
//  def main(args:Array[String]): Unit={
//    featureExtraction()
//    return 0
//    val conf = new SparkConf()
//      .setAppName("FPG")
//      .setMaster("local[4]").set("spark.executor.memory", "2g").set("spark.driver.maxResultSize","4g")
//    val sc = new SparkContext(conf)
//    var fields = sc.textFile("/Users/prateek.jain/guavus/urlcategorization/urlcategorization/Python/Scripts/src/Offline/complete.txt",20).map(s => s.trim.split("\t"))
//    fields = fields.filter(x => !x{1}.equals("PROBLEM")).filter(x => !x{1}.contains("404 Not Found"))
//      .filter(x => !x{1}.contains("Forbidden")).filter(x => !x{1}.contains("503 Service")).filter(x => !x{1}.contains("File not found"))
//      .filter(x => !x{1}.contains("Service Unavailable")).filter(x => !x{1}.contains("Access Denied"))
//      .filter(x => !x{1}.contains("Server Error")).filter(x => !x{1}.contains("Server Error")).filter(x => !x{1}.contains("404 - Not Found"))
//      .filter(x => !x{1}.contains("Invalid URL")).filter(x => !x{1}.contains("Not Found")).filter(x => !x{1}.contains("Bad Request"))
//      .filter(x => !x{1}.contains("Error 404")).filter(x => !x{1}.contains("HTTP Status")).filter(x => !x{1}.equals(""))
//      .filter(x => !x{1}.contains("is down for maintenance")).filter(x => !x{1}.contains("404. Thatís an error."))
//      .filter(x => !x{1}.contains("The system is temporarily unavailable. We apologize for any inconvenience. Please try again later."))
//      .filter(x => !x{1}.contains("Will be right back...")).filter(x => !x{1}.startsWith("ERROR")).filter(x => !x{1}.startsWith("Error"))
//      .filter(x => !x{1}.equals("Unsupported Media Type")).filter(x => !x{1}.equals("Http/1.1 Service Unavailable")).filter(x => !x{1}.contains("This site is under construction"))
//    println("Data Count:"+fields.count())
//    //val categories = fields.map(x => x{2}).distinct().toArray()
//    //println(categories.count())
//
//    var indFields = fields.zipWithIndex().map(x => (x._2,stemming(x._1)))
//    //indFields.take(5).foreach(x => println(x._1{1} + x._2.toString))
//    //fields.map(x => x{1}.split(" ")).take(5).foreach(x => x.foreach(println))
//    //fields.take(5).foreach(x => println(x{1}))
//    val hashingTF = new HashingTF()
//    val tf: RDD[Vector] = hashingTF.transform(indFields.map(x => letsee(x._2)))
//    tf.cache()
//    val idf = new IDF().fit(tf)
//    val tfidf = idf.transform(tf).zipWithIndex().map(x => (x._2,x._1))
//    //println(tfidf.count())
//
//    val categor = indFields.map(x => x._2{2}).distinct().zipWithIndex()
//    categor.foreach(x => categories = categories + (x._1 -> x._2))
//
//      val mainData = indFields.join(tfidf).map(x => (x._1, x._2._1 {0}, x._2._1 {1}, convert(x._2._1 {2}), x._2._2))
//      //dddd.take(5).foreach(x => println(x._1+" "+x._2._1{0}+" "+x._2._1{1}+" "+x._2._2))
//      //val main: RDD[Tuple5[Long,String,String,String,Vector]] = mainData.map(x => (x._1,x._2._1{0},x._2._1{1},x._2._1{2},x._2._2))
//      println("count:" + mainData.count())
//      val splits = mainData.randomSplit(Array(0.8, 0.2), seed = 10L)
//      val training = splits(0)
//      val test = splits(1)
//
//      var modelData: RDD[LabeledPoint] = training.map(x => LabeledPoint(x._4, x._5))
//      //var modelData: RDD[LabeledPoint] = mainData.map(x => LabeledPoint(x._4, x._5))
//
//      //Delete Data
//      fields.unpersist()
//      indFields.unpersist()
//      tf.unpersist()
//      tfidf.unpersist()
//      //mainData.filter(x => x._1 < 5).foreach(x => println(x._1+" "+x._2+" "+x._3+" "+x._4+" "+x._5))
//
//
//
//      //val urlMap:RDD[Tuple2[Vector,String]] = mainData.map(x => (x._5,x._2))
//      //modelData.foreach(x => println(x))
//      //println(modelData.count())
//      //return 0
//      //val oneData = modelData.filter(x => x.label.equals(1.0))
//      //var zeroData = modelData.filter(x => !x.label.equals(1.0))
//      //println(oneData.count()/zeroData.count().toDouble)
//      //zeroData = zeroData.sample(false, oneData.count() / zeroData.count().toDouble, seed = 11L)
//      //modelData = oneData.union(zeroData)
//      //println(zeroData.count())
//
//      //model(modelData)
//      model(modelData,test)
//    categories.foreach(println)
//    //println(dddd.count())
//    //indTfidf.take(5).foreach(println)
//  }
//
//  //(bi-classifier)
//  /*def main(args:Array[String]): Unit={
//    val conf = new SparkConf()
//      .setAppName("FPG")
//      .setMaster("local[4]").set("spark.executor.memory", "2g")
//    val sc = new SparkContext(conf)
//    var fields = sc.textFile("/Users/prateek.jain/guavus/urlcategorization/urlcategorization/Python/Scripts/src/Offline/complete.txt",12).map(s => s.trim.split("\t"))
//    fields = fields.filter(x => !x{1}.equals("PROBLEM"))
//    println(fields.count())
//    val categories = fields.map(x => x{2}).distinct().toArray()
//    //println(categories.count())
//
//    var indFields = fields.zipWithIndex().map(x => (x._2,stemming(x._1)))
//    //indFields.take(5).foreach(x => println(x._1{1} + x._2.toString))
//    //fields.map(x => x{1}.split(" ")).take(5).foreach(x => x.foreach(println))
//    //fields.take(5).foreach(x => println(x{1}))
//    val hashingTF = new HashingTF()
//    val tf: RDD[Vector] = hashingTF.transform(indFields.map(x => letsee(x._2)))
//    tf.cache()
//    val idf = new IDF().fit(tf)
//    val tfidf = idf.transform(tf).zipWithIndex().map(x => (x._2,x._1))
//    //println(tfidf.count())
//
//    for(str <- categories) {
//      val mainData = indFields.join(tfidf).map(x => (x._1, x._2._1 {
//        0
//      }, x._2._1 {
//        1
//      }, convert(x._2._1 {
//        2
//      },str), x._2._2))
//      //dddd.take(5).foreach(x => println(x._1+" "+x._2._1{0}+" "+x._2._1{1}+" "+x._2._2))
//      //val main: RDD[Tuple5[Long,String,String,String,Vector]] = mainData.map(x => (x._1,x._2._1{0},x._2._1{1},x._2._1{2},x._2._2))
//      println("count:" + mainData.count())
//      val splits = mainData.randomSplit(Array(0.7, 0.3), seed = 11L)
//      val training = splits(0).cache()
//      val test = splits(1)
//
//      //Delete Data
//      fields.unpersist()
//      indFields.unpersist()
//      tf.unpersist()
//      tfidf.unpersist()
//      //mainData.filter(x => x._1 < 5).foreach(x => println(x._1+" "+x._2+" "+x._3+" "+x._4+" "+x._5))
//      var modelData: RDD[LabeledPoint] = training.map(x => LabeledPoint(x._4, x._5))
//      //val urlMap:RDD[Tuple2[Vector,String]] = mainData.map(x => (x._5,x._2))
//      //modelData.foreach(x => println(x))
//      //println(modelData.count())
//      //return 0
//      val oneData = modelData.filter(x => x.label.equals(1.0))
//      var zeroData = modelData.filter(x => !x.label.equals(1.0))
//      //println(oneData.count()/zeroData.count().toDouble)
//      zeroData = zeroData.sample(false, oneData.count() / zeroData.count().toDouble, seed = 11L)
//      modelData = oneData.union(zeroData)
//      //println(zeroData.count())
//
//      model(modelData, test,str)
//    }
//    list.foreach(println)
//    //println(dddd.count())
//    //indTfidf.take(5).foreach(println)
//  }*/
//
//  def ngrams(url:String): String = {
//    val split = SplitHost.fromURL(url)
//    if(split == null)
//      return "PROBLEM1"
//    val mainURL = split.domain + "." + split.tld
//
//    var restURL:String = null
//    if(url.split(mainURL).size > 1) {
//      restURL = url.split(mainURL) {1}
//    }
//    else{
//      restURL = ""
//    }
//    val domain_group = split.domain +"."+split.subdomain
//    val url_stop_words = Set("", "com", "http", "https", "www", "htm", "html", "org", "index", "untitled")
//    val restURL_keyWords = (split_delimiter(restURL) -- url_stop_words).toList
//    val domain_group_keywords = split_delimiter(domain_group) -- url_stop_words
//
//    var tokens:List[String] = List.empty
//    for(str <- domain_group_keywords){
//      tokens = get_ngram(str) ::: tokens
//    }
//    tokens = restURL_keyWords ::: tokens
//    tokens = suffix_keywords(split.tld) ::: tokens
//    var stemmedWords = stemming(tokens.toArray).toList
//    return stemmedWords.mkString(" ")
//  }
//
//  def suffix_keywords(str:String):List[String]={
//    if(str.equals("tv"))
//      return List("tv")
//    else if(str.equals("edu"))
//      return List("education")
//    else if(str.contains("gov"))
//      return List("government")
//    return List.empty
//  }
//
//  def get_ngram(str:String):List[String] = {
//    var ngram:List[String] = List.empty
//    for(c <- Range(3,6+1)){
//      for(i <- Range(0,str.length + 1 - c)){
//        ngram = str.substring(i,i+c) :: ngram
//      }
//    }
//    return ngram
//  }
//
//  def split_delimiter(str:String):Set[String] = {
//    val data = str.split("-|_|\\.|://|/|%|\\+|&|=|#|,|\\?|\\:")
//    return data.toSet
//  }
//
//  def stemming(arr:Array[String]): Array[String]={
//    var str = ""
//    try {
//      str = arr{1}
//    }
//    catch{
//      case _: Throwable => return arr
//    }
//    var splt = str.split(" ")
//    var result:List[String] = List.empty
//    //print(arr{0})
//
//      for (s <- splt) {
//        val snowballStemmer:SnowballStemmer = new englishStemmer();
//        snowballStemmer.setCurrent(s.toLowerCase.replaceAll("[^a-z0-9]", ""))
//        snowballStemmer.stem()
//        result = snowballStemmer.getCurrent() :: result
//    }
//
//    str = result.mkString(" ")
//    arr{1} = str
//    return arr
//  }
//
//  //Logistic Regression
//  /*def model(trainingData:RDD[LabeledPoint],testData:RDD[(Long,String,String,Double,Vector)]): Unit={
//    //val splits = data.randomSplit(Array(0.7, 0.3), seed = 11L)
//    //val (trainingData, testData) = (splits(0), splits(1))
//
//    val model = new LogisticRegressionWithLBFGS()
//
//    model.setNumClasses(25).optimizer.
//      setNumIterations(1).
//      setRegParam(1)
//    trainingData.cache()
//
//    val model2 = model.run(trainingData)
//
//    val predictionAndLabel = testData.map(p => (model2.predict(p._5),p._4,p._2))
//    val accuracy = 1.0 * predictionAndLabel.filter(x => x._1 == x._2).count() / testData.count()
//    predictionAndLabel.foreach(println)
//    println(accuracy)
//    println("Logic REgression")
//  }*/
//
//  //Naive Bayes- best abhi tak (data pre-divided)
//  def model(trainingData:RDD[LabeledPoint],testData:RDD[(Long,String,String,Double,Vector)]): Unit={
//    //val splits = data.randomSplit(Array(0.7, 0.3), seed = 11L)
//    //val (trainingData, testData) = (splits(0), splits(1))
//
//    val model = NaiveBayes.train(trainingData, lambda = 600000.0, modelType = "multinomial")
//
//    val predictionAndLabel = testData.map(p => (model.predict(p._5),p._4,p._2,model.predictProbabilities(p._5),model.predictProbabilities(p._5).size))
//    val accuracy = 1.0 * predictionAndLabel.filter(x => x._1 == x._2).count() / testData.count()
//    predictionAndLabel.foreach(println)
//    println(accuracy)
//  }
//
//  def model(data:RDD[LabeledPoint]): Unit={
//    val splits = data.randomSplit(Array(0.7, 0.3), seed = 11L)
//    val (trainingData, testData) = (splits(0), splits(1))
//
//    val model = NaiveBayes.train(trainingData, lambda = 1.0, modelType = "multinomial")
//
//    val predictionAndLabel = testData.map(p => (model.predict(p.features), p.label))
//    val accuracy = 1.0 * predictionAndLabel.filter(x => x._1 == x._2).count() / testData.count()
//
//
//    println(accuracy)
//
//  }
//
//
//  //SVMwithSGD with symmetric data
//  /*def model(training:RDD[LabeledPoint],test:RDD[(Long,String,String,Double,Vector)],str:String): Unit={
//    // Split data into training (60%) and test (40%).
//    /*val splits = data.randomSplit(Array(0.6, 0.4), seed = 11L)
//    val training = splits(0).cache()
//    val test = splits(1)*/
//
//    // Run training algorithm to build the model
//    //val numIterations = 100
//    val svmAlg = new SVMWithSGD()
//    svmAlg.optimizer.
//      setNumIterations(200).
//      setRegParam(0.1)
//    val model = svmAlg.run(training)
//    //val model = SVMWithSGD.train(training, numIterations)
//
//    // Clear the default threshold.
//    model.clearThreshold()
//    //model.setThreshold(-5.0)
//
//    // Compute raw scores on the test set.
//    val scoreAndLabels = test.map { point =>
//      val score = model.predict(point._5)
//      ((score, point._4),point._2)
//    }
//
//    val forMapping = scoreAndLabels.map(x => (x._2,x._1._2))
//    println("testddd"+test.count())
//    println("trainingddd"+training.count())
//    println("scpreadd"+scoreAndLabels.count())
//
//
//    // Get evaluation metrics.
//    //println(scoreAndLabels.filter(x=> x._1._2.equals(1.0)).count())
//    //println(scoreAndLabels.filter(x=> (x._1._2.equals(1.0) && x._1._1 < 0)).count())
//    //scoreAndLabels.filter(x=> (x._1._2.equals(1.0) && x._1._1 < 0)).foreach(println)// || (x._1._2.equals(0.0) && x._1._1 > 0)).foreach(println)
//    println("ones"+scoreAndLabels.filter(x=> (x._1._2.equals(1.0) && x._1._1 < 0)).count())
//    val metrics = new BinaryClassificationMetrics(scoreAndLabels.map(x => x._1))
//    val auROC = metrics.areaUnderROC()
//    list = list.::(str+": Area under ROC = " + auROC)
//    println(str+": Area under ROC = " + auROC)
//  }*/
//
//
//  //SVMwithSGD
//  /*def model(training:RDD[LabeledPoint],test:RDD[(Long,String,String,Double,Vector)],str:String): Unit={
//    // Split data into training (60%) and test (40%).
//    /*val splits = data.randomSplit(Array(0.6, 0.4), seed = 11L)
//    val training = splits(0).cache()
//    val test = splits(1)*/
//
//    // Run training algorithm to build the model
//    //val numIterations = 100
//    val svmAlg = new SVMWithSGD()
//    svmAlg.optimizer.
//      setNumIterations(100).
//      setRegParam(0.1)
//    val model = svmAlg.run(training)
//    //val model = SVMWithSGD.train(training, numIterations)
//
//    // Clear the default threshold.
//    model.clearThreshold()
//    //model.setThreshold(-5.0)
//
//    // Compute raw scores on the test set.
//    val scoreAndLabels = test.map { point =>
//      val score = model.predict(point._5)
//      ((score, point._4),point._2)
//    }
//
//    val forMapping = scoreAndLabels.map(x => (x._2,x._1._2))
//    println("testddd"+test.count())
//    println("trainingddd"+training.count())
//    println("scpreadd"+scoreAndLabels.count())
//
//
//    // Get evaluation metrics.
//    //println(scoreAndLabels.filter(x=> x._1._2.equals(1.0)).count())
//    //println(scoreAndLabels.filter(x=> (x._1._2.equals(1.0) && x._1._1 < 0)).count())
//    //scoreAndLabels.filter(x=> (x._1._2.equals(1.0) && x._1._1 < 0)).foreach(println)// || (x._1._2.equals(0.0) && x._1._1 > 0)).foreach(println)
//    println("ones"+scoreAndLabels.filter(x=> (x._1._2.equals(1.0) && x._1._1 < 0)).count())
//    val metrics = new BinaryClassificationMetrics(scoreAndLabels.map(x => x._1))
//    val auROC = metrics.areaUnderROC()
//    list = list.::(str+": Area under ROC = " + auROC)
//    println(str+": Area under ROC = " + auROC)
//  }*/
//
//  //Random Forest Classifier
//  /*def model(data:RDD[LabeledPoint]): Unit={
//    val splits = data.randomSplit(Array(0.7, 0.3))
//    val (trainingData, testData) = (splits(0), splits(1))
//    // Train a RandomForest model.
//    // Empty categoricalFeaturesInfo indicates all features are continuous.
//
//    val numClasses = 25
//    val categoricalFeaturesInfo = Map[Int, Int]()
//    val numTrees = 3 // Use more in practice.
//    val featureSubsetStrategy = "auto" // Let the algorithm choose.
//    val impurity = "gini"
//    val maxDepth = 25
//    val maxBins = 25
//    val model = RandomForest.trainClassifier(trainingData, numClasses, categoricalFeaturesInfo,
//      numTrees, featureSubsetStrategy, impurity, maxDepth, maxBins)
//    val treeStrategy = Strategy.defaultStrategy("Classification")
//    /*val model = RandomForest.trainClassifier(trainingData, treeStrategy,
//      numTrees, featureSubsetStrategy,seed = 12345)*/
//
//    // Evaluate model on test instances and compute test error
//    val labelAndPreds = testData.map { point =>
//      val prediction = model.predict(point.features)
//      (point.label, prediction)
//    }
//    val testErr = labelAndPreds.filter(r => r._1 != r._2).count.toDouble / testData.count()
//    println("Test Error = " + testErr)
//    println("Learned classification forest model:\n" + model.toDebugString)
//  }*/
//
//  def convert(str:String): Double = {
//    if(!categories.contains(str)) {
//      categories = categories + (str -> cat)
//      //cat = cat + 1.0
//    }
//    return categories.getOrElse(str,-1.0)
//  }
//
//  /*def convert(str:String,actual:String): Double = {
//    if(str.contains(actual))
//      return 1.0
//    else
//      return 0.0
//  }*/
//
//  def letsee(x:Array[String]): Seq[String]={
//    try{
//      return x{1}.split(" ").toSeq
//    }
//    catch{
//      case _: Throwable => return Seq.empty[String]
//    }
//  }
//  def featureExtraction(): Unit ={
//    val conf = new SparkConf()
//      .setAppName("Extraction")
//      .set("spark.rdd.compress","true").set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
//      .set("spark.kryoserializer.buffer.max","1024m")
//
//    val sc = new SparkContext(conf)
//    val input = sc.textFile("/ds/urlcat/production.txt")
//    val data = input.repartition(120)
//    //println(data.count())
//    val fields: RDD[Array[String]] = data.map(s => s.trim.split("\t"))
//    val urls: RDD[Tuple2[String,String]] = fields.map(s => (s{0},s{1}))
//    //val t1: RDD[String] = fields.map(s => s{1})
//    //urls.foreach(println)
//    //println(urls.count())
//    println("REACHED")
//    try {
//      val content: RDD[String] = urls.map(s => (s._1 + "\t" + extract(s._1) + "\t" + ngrams(s._1) + "\t" + s._2))
//      println("DONE")
//      content.saveAsTextFile("/ds/urlcat/extractedData/")
//    }
//    catch{
//      case e=>println("LAST"+e.printStackTrace())
//    }
//
//
//    //content.foreach(println)
//    //urls.foreach(s => extract(s))
//
//  }
//
//  def extract(str: String): String ={
//    var entity:HttpEntity = null
//    //val str = "www.suboxone.com:443"
//    try {
//      println("WOAHHH"+str)
//      val httpget:HttpGet = new HttpGet(str);
//      println("DDDDD")
//      val httpParams = new BasicHttpParams();
//      HttpConnectionParams.setConnectionTimeout(httpParams, 60000);
//      val client:HttpClient = new DefaultHttpClient(httpParams);
//      println("STARTED")
//      implicit  val future = Future{client.execute(httpget)}
//      println("WHAT")
//      val response:HttpResponse = Await.result(future, 30 seconds)
//      //val response:HttpResponse = client.execute(httpget);
//      println("OKAY")
//      entity = response.getEntity();
//    }
//    catch{
//      case e => println("Got some other kind of exception" + e.printStackTrace())
//      //case _: Throwable => println("Got some other kind of exception")
//    }
//    if(entity != null){
//      //val ipStream = new ByteArrayInputStream(str.getBytes());
//      try {
//        val ipStream: InputStream = entity.getContent()
//        println("EEEE1")
//        val textHandler: BodyContentHandler = new BodyContentHandler(-1);
//        println("EEEE1.2")
//        val metadata: Metadata = new Metadata();
//        println("EEEE1.3")
//        val parser: AutoDetectParser = new AutoDetectParser();
//        println("EEEE2")
//        parser.parse(ipStream, textHandler, metadata);
//        println("EEEE3")
//        //println(str)
//        //ipStream.close();
//        //println("Title: " + metadata.get("title"));
//        //println("Author: " + metadata.get("Author"));
//        //println("content: " + textHandler.toString());
//        var content: String = textHandler.toString
//        content = content.replace("\n", " ")
//        content = content.replace("\t", "")
//        content = content.trim
//        var sent: Array[String] = content.split(" ")
//        var word: Array[String] = sent.filter(!_.equals(""))
//        content = word.mkString(" ")
//        content = content.trim
//        println("EEEE4")
//        metadata.add("title","")
//        var title: String = metadata.get("title")
//        println("EEEE5")
//        title = title.replace("\n", " ")
//        title = title.replace("\t", "")
//        title = title.trim
//        sent = title.split(" ")
//        word = sent.filter(!_.equals(""))
//        title = word.mkString(" ")
//        title = title.trim
//        //println(string)
//        println("EEEE6")
//        //metadata.names().foreach(println)
//        metadata.add("keywords","")
//        var keyword: String = metadata.get("keywords")
//        println("EEEE7")
//        keyword = keyword.replace("\n", "")
//        keyword = keyword.replace("\t", "")
//        keyword = keyword.trim
//        sent = keyword.split(" ")
//        word = sent.filter(!_.equals(""))
//        keyword = word.mkString(" ")
//        keyword = keyword.trim
//        Thread.sleep(1000)
//        return content+"\t"+title+"\t"+keyword
//      }
//      catch{
//        case e:Exception => println("Got some OTHER kind of exception" + e.printStackTrace())
//          Thread.sleep(1000)
//
//          return "PROBLEM2"
//      }
//    }
//    else{
//      Thread.sleep(1000)
//      return "PROBLEM1"
//      //println("None"+str)
//    }
//  }
//}
