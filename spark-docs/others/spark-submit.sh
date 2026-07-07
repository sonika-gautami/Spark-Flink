


/usr/lib/spark2/bin/spark-submit
--name anyname1
--master yarn-client
--queue queue1
--conf spark.scheduler.allocation.file=/tmp/poolConfig.xml
--properties-file /tmp/spark.properties
--files /tmp/log4j-executor.properties,/tmp/config.ini
--class sample.Main
--jars /tmp/app.jar
--driver-java-options '-XX:-ResizePLAB' /tmp/app.jar


/usr/hdp/3.1.0.0-78/spark2/bin/spark-submit
 --master yarn-cluster
 --archives /tmp/tartocpoy.tar
 --files /tmp/log4j-executor.properties,/tmp/spark.properties,/tmp/config.ini,/tmp/hdfs_kerberos.properties
 --queue default
 --class sample.Main
  /tmp/app.jar