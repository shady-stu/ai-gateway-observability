package com.aigateway.streaming

import com.aigateway.config.AppConfig
import com.aigateway.model.GatewayEvent
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, from_json}

/** Reads the gateway Kafka topic and parses its JSON values into event rows. */
object KafkaSource {
  def readAndParse(spark: SparkSession): DataFrame = {
    val kafkaRows = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", AppConfig.Kafka.bootstrapServers)
      .option("subscribe", AppConfig.Kafka.topic)
      .option("startingOffsets", "latest")
      .load()

    kafkaRows
      .select(
        from_json(
          col("value").cast("string"),
          GatewayEvent.schema,
          Map("mode" -> "PERMISSIVE")
        ).as("event")
      )
      .select("event.*")
  }
}
