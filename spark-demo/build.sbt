// build.sbt — Apache Spark 4.1.1 demo for streaming interview prep
//
// Spark 4.1.1 facts (confirmed against spark.apache.org/docs/latest):
//   - Scala 2.13 only (Scala 2.12 dropped in Spark 4.0)
//   - Java 17 or 21
//   - transformWithState is the replacement for flatMapGroupsWithState
//
// Run:  sbt run
// Or:   sbt "runMain com.infoblox.prep.StreamingDemo"

name         := "spark-streaming-interview-prep"
version      := "0.1.0"
scalaVersion := "2.13.17"

// Match Spark 4.x JVM requirement
ThisBuild / javacOptions ++= Seq("-source", "17", "-target", "17")

val sparkVersion = "4.1.1"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql"        % sparkVersion,
  "org.apache.spark" %% "spark-streaming"  % sparkVersion,
  "org.slf4j"        %  "slf4j-simple"     % "2.0.13"
)

// Spark needs reflective access to JDK internals on Java 17+
// (without these, you get InaccessibleObjectException at runtime)
javaOptions ++= Seq(
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
)

// Required so the java options above actually take effect at runtime
fork := true

// Speed up startup during demo
Compile / run / mainClass := Some("com.infoblox.prep.StreamingDemo")
