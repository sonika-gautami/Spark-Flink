// ─────────────────────────────────────────────────────────────────────────────
// Spark AQE Demo — Build Definition
// Spark 4.1.x  |  Scala 2.13  |  Java 17+
// ─────────────────────────────────────────────────────────────────────────────
name         := "spark-aqe-demo"
organization := "com.aqe"
version      := "1.0.0"
scalaVersion := "2.13.17"

// ── Dependency versions ──────────────────────────────────────────────────────
val sparkVersion      = "4.1.1"
val prometheusVersion = "0.16.0"
val logbackVersion    = "1.4.14"
val scalaLoggingVersion = "3.9.5"
val typesafeVersion   = "1.4.3"

// ── Core dependencies ────────────────────────────────────────────────────────
libraryDependencies ++= Seq(
  // Spark — compile scope (not provided) so we can run locally with sbt run
  "org.apache.spark" %% "spark-core" % sparkVersion, // % Provided,
  "org.apache.spark" %% "spark-sql" % sparkVersion, // % Provided,
  "org.apache.spark" %% "spark-streaming" % sparkVersion, // % Provided,
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,

  // Prometheus — metrics exposed on :8090/metrics, scraped by Grafana/Prometheus
  "io.prometheus" % "simpleclient"            % prometheusVersion,
  "io.prometheus" % "simpleclient_hotspot"    % prometheusVersion,
  "io.prometheus" % "simpleclient_httpserver" % prometheusVersion,

  // Logging
  "com.typesafe.scala-logging" %% "scala-logging" % scalaLoggingVersion,
  "ch.qos.logback"              % "logback-classic" % logbackVersion,

  // Config
  "com.typesafe" % "config" % typesafeVersion,
)

// ── Assembly plugin — fat JAR ─────────────────────────────────────────────────
assembly / assemblyJarName := s"${name.value}-${version.value}-assembly.jar"

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", _*) => MergeStrategy.concat
  case PathList("META-INF", _*)             => MergeStrategy.discard
  case PathList("reference.conf")           => MergeStrategy.concat
  case PathList("application.conf")         => MergeStrategy.concat
  case _                                    => MergeStrategy.first
}

assembly / assemblyOption ~= { _.withIncludeScala(true) }

// ── Compiler flags ────────────────────────────────────────────────────────────
scalacOptions ++= Seq(
  "-encoding", "utf8",
  "-deprecation",
  "-feature",
  "-unchecked",
)

// ── Main class ───────────────────────────────────────────────────────────────
Compile / mainClass  := Some("com.aqe.job.AQEDemoJob")
assembly / mainClass := Some("com.aqe.job.AQEDemoJob")

// ── Run settings — increase heap for local Spark ─────────────────────────────
// fork=true is required so javaOptions (--add-opens, -Xmx) are passed to the JVM.
fork := true

// -XX:+UseG1GC --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
javaOptions ++= Seq(
  "-Xmx4g",
  "-XX:+UseG1GC",
  // Required for Spark 4.x on Java 17+
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
)
