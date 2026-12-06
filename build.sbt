ThisBuild / version := "1.0.0"
ThisBuild / scalaVersion := "2.13.18"

lazy val sparkVersion = "4.3.0"
lazy val kafkaVersion = "4.4.0"
lazy val mongoConnectorVersion = "10.4.0"

lazy val root = (project in file("."))
  .settings(
    name := "ai-gateway-observability",

    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkVersion,
      "org.apache.spark" %% "spark-sql" % sparkVersion,
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
      "org.apache.kafka" % "kafka-clients" % kafkaVersion,
      "org.mongodb.spark" %% "mongo-spark-connector" % mongoConnectorVersion,
      "com.typesafe" % "config" % "1.4.3",
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),

    scalacOptions ++= Seq(
      "-deprecation",
      "-feature",
      "-unchecked",
      "-encoding",
      "UTF-8"
    ),

    Test / parallelExecution := false
  )