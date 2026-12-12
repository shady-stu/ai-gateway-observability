
ThisBuild / version := "1.0.0"
ThisBuild / scalaVersion := "2.13.18"

lazy val sparkVersion = "4.3.0"
lazy val mongoConnectorVersion = "11.2.0"

lazy val root = (project in file("."))
  .settings(
    name := "ai-gateway-observability",

    libraryDependencies ++= Seq(

      // Apache Spark
      "org.apache.spark" %% "spark-core" % sparkVersion % Provided,
      "org.apache.spark" %% "spark-sql" % sparkVersion % Provided,

      // Spark Structured Streaming - Kafka.
      // Compile scope on purpose: the apache/spark:4.3.0 image ships NO Kafka jars
      // in /opt/spark/jars (verified), so the assembly must bundle them
      // (spark-sql-kafka + kafka-clients). spark-core/sql stay Provided.
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,

      // MongoDB Spark Connector
      "org.mongodb.spark" %% "mongo-spark-connector" %
        mongoConnectorVersion,

      // Configuration
      "com.typesafe" % "config" % "1.4.3",
      "io.github.cdimascio" % "dotenv-java" % "3.2.0",
      // Testing
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),

    scalacOptions ++= Seq(
      "-deprecation",
      "-feature",
      "-unchecked",
      "-encoding",
      "UTF-8"
    ),

    Test / parallelExecution := false,

    // Assembly configuration
    assembly / assemblyJarName :=
      "ai-gateway-observability.jar",

    assembly / mainClass :=
      Some("com.aigateway.streaming.GatewayStreamingApp"),

    // scala-library is shipped with the Spark runtime; do not duplicate it in the fat JAR.
    assembly / assemblyOption :=
      (assembly / assemblyOption).value.withIncludeScala(false),

    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "services", _*) =>
        MergeStrategy.concat

      case PathList("META-INF", "MANIFEST.MF") =>
        MergeStrategy.discard

      case PathList("META-INF", _*) =>
        MergeStrategy.discard

      case "reference.conf" =>
        MergeStrategy.concat

      case "application.conf" =>
        MergeStrategy.concat

      case _ =>
        MergeStrategy.first
    }
  )
