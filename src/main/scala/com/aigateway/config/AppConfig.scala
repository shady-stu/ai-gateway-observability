
package com.aigateway.config

import com.typesafe.config.{Config, ConfigFactory}

object AppConfig {

  private val config: Config =
    ConfigFactory.load().getConfig("app")

  // Kafka Configuration
  object Kafka {

    val bootstrapServers: String =
      config.getString("kafka.bootstrap-servers")

    val topic: String =
      config.getString("kafka.topic")

    val consumerGroup: String =
      config.getString("kafka.consumer-group")
  }

  // MongoDB Configuration
  object Mongo {

    val uri: String =
      config.getString("mongo.uri")

    val database: String =
      config.getString("mongo.database")

    val rawLogsCollection: String =
      config.getString("mongo.collections.raw-logs")

    val metricsCollection: String =
      config.getString("mongo.collections.metrics")
  }

  // Spark Checkpoint Configuration
  object Checkpoints {

    val basePath: String =
      config.getString("checkpoints.base-path")

    val gateway: String =
      config.getString("checkpoints.gateway")

    val analytics: String =
      config.getString("checkpoints.analytics")
  }
}
