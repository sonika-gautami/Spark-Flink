// ─────────────────────────────────────────────────────────────
// Spark Structured Streaming Pipeline — Build Definition
// ─────────────────────────────────────────────────────────────
name         := "spark-streaming-pipeline"
organization := "com.pipeline"
version      := "1.0.0"
scalaVersion := "2.12.18"

// ── Dependency versions ──────────────────────────────────────
val sparkVersion       = "3.5.0"
val kafkaVersion       = "3.5.0"
val clickhouseVersion  = "0.6.0"
val prometheusVersion  = "0.16.0"
val logbackVersion     = "1.4.11"
val scalaLoggingVersion= "3.9.5"
val typesafeVersion    = "1.4.2"
val scalatestVersion   = "3.2.17"
val mockitoVersion     = "5.6.0"

// ── Core dependencies ────────────────────────────────────────
libraryDependencies ++= Seq(
  // Spark — provided at runtime (cluster supplies them)
  "org.apache.spark" %% "spark-core"               % sparkVersion % Provided,
  "org.apache.spark" %% "spark-sql"                % sparkVersion % Provided,
  "org.apache.spark" %% "spark-streaming"          % sparkVersion % Provided,
  "org.apache.spark" %% "spark-sql-kafka-0-10"     % sparkVersion,

  // ClickHouse JDBC
  "com.clickhouse"    % "clickhouse-jdbc"          % clickhouseVersion,

  // Prometheus client — exposed on :8090 by StreamingQueryListener
  "io.prometheus"     % "simpleclient"             % prometheusVersion,
  "io.prometheus"     % "simpleclient_hotspot"     % prometheusVersion,
  "io.prometheus"     % "simpleclient_httpserver"  % prometheusVersion,

  // Logging
  "com.typesafe.scala-logging" %% "scala-logging"  % scalaLoggingVersion,
  "ch.qos.logback"    % "logback-classic"          % logbackVersion,
  "net.logstash.logback" % "logstash-logback-encoder" % "7.4",  // JSON logs

  // Config
  "com.typesafe"      % "config"                   % typesafeVersion,

  // Test
  "org.scalatest"    %% "scalatest"                % scalatestVersion   % Test,
  "org.mockito"       % "mockito-core"             % mockitoVersion     % Test,
  "org.apache.spark" %% "spark-sql"                % sparkVersion       % Test classifier "tests",
)

// ── Assembly plugin — fat JAR for spark-submit ───────────────
assembly / assemblyJarName := s"${name.value}-${version.value}-assembly.jar"

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", xs @ _*)    => MergeStrategy.concat
  case PathList("META-INF", xs @ _*)                => MergeStrategy.discard
  case PathList("reference.conf")                   => MergeStrategy.concat
  case PathList("application.conf")                 => MergeStrategy.concat
  case x                                            => MergeStrategy.first
}

// Mark Spark as provided so it's excluded from the fat JAR
assembly / assemblyOption ~= {
  _.withIncludeScala(false)
}

// ── Compiler flags ───────────────────────────────────────────
scalacOptions ++= Seq(
  "-encoding", "utf8",
  "-deprecation",
  "-feature",
  "-unchecked",
  "-Xfatal-warnings",
  "-Xlint",
  "-Ywarn-unused-import",
)

// ── Test settings ────────────────────────────────────────────
Test / fork                  := true
Test / parallelExecution     := false
Test / javaOptions           += "-Xmx4g"
