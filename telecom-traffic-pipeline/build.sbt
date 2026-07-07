// ============================================================================
// Telecom Traffic Analytics Pipeline — Spark + Hive
// ----------------------------------------------------------------------------
// Build: sbt clean assembly  -> target/scala-2.12/telecom-traffic-pipeline-assembly-<ver>.jar
// Submit the fat jar via spark-operator (see k8s/spark-application-batch.yaml).
// ============================================================================

ThisBuild / organization := "com.ntt"
ThisBuild / version      := "0.1.0"
ThisBuild / scalaVersion := "2.12.18"   // Spark 3.5 also supports 2.13; match your spark-operator image

// IMPORTANT: set this to the EXACT Spark version baked into your spark-operator
// executor/driver image. Mismatches between this and the runtime cause subtle failures.
val sparkVersion = "3.5.1"

lazy val root = (project in file("."))
  .settings(
    name := "telecom-traffic-pipeline",

    libraryDependencies ++= Seq(
      // Spark is "provided": it is on the cluster classpath, do NOT bundle it.
      "org.apache.spark" %% "spark-sql"  % sparkVersion % Provided,
      "org.apache.spark" %% "spark-hive" % sparkVersion % Provided,

      // Kafka source for the thin Structured Streaming ingest job.
      // Bundled into the fat jar (or pass via --packages at submit time instead).
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,

      // RoaringBitmap: exact, reaggregatable unique-MSISDN sets (also gives exact distinct count).
      // ⚠️ Spark already ships a transitive RoaringBitmap (used internally by MapStatus).
      //    If you hit NoSuchMethod/LinkageError at runtime, either:
      //      (a) align this version with `spark-core`'s bundled one, or
      //      (b) shade it in assembly (see shadeRules below — currently commented out).
      "org.roaringbitmap" % "RoaringBitmap" % "1.3.0",

      "org.scalatest" %% "scalatest" % "3.2.18" % Test
    ),

    // ---- sbt-assembly (fat jar) ----
    assembly / assemblyJarName := s"${name.value}-assembly-${version.value}.jar",

    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", _ @ _*) => MergeStrategy.discard
      case "module-info.class"          => MergeStrategy.discard
      case x                            => MergeStrategy.first
    }

    // ---- Optional: shade RoaringBitmap to dodge the Spark-bundled-version clash ----
    // assembly / assemblyShadeRules := Seq(
    //   ShadeRule.rename("org.roaringbitmap.**" -> "shaded.roaring.@1").inAll
    // )
  )
