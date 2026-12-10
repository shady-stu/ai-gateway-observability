
package com.aigateway.config
import io.github.cdimascio.dotenv.Dotenv
import com.typesafe.config.{Config, ConfigFactory}

object AppConfig {

  private val dotenv = Dotenv.configure()
    .directory(".")
    .ignoreIfMissing()
    .load()

  dotenv.entries().forEach { entry =>
    if (!sys.env.contains(entry.getKey)) {
      System.setProperty(entry.getKey, entry.getValue)
    }
  }

  private val config: Config =
    ConfigFactory.load().getConfig("app")

  // Kafka Configuration
  object Kafka {

    private val kafkaConfig = config.getConfig("kafka")

    val bootstrapServers: String =
      sys.env.getOrElse(
        "KAFKA_BOOTSTRAP_SERVERS",
        kafkaConfig.getString("bootstrap-servers")
      )

    val topic: String =
      sys.env.getOrElse(
        "KAFKA_TOPIC",
        kafkaConfig.getString("topic")
      )

    val consumerGroup: String =
      kafkaConfig.getString("consumer-group")

    val eventsPerSecond: Int =
      sys.env.get("EVENTS_PER_SECOND")
        .map(_.toInt)
        .getOrElse(kafkaConfig.getInt("events-per-second"))

    // Producer Settings
    val acks: String = kafkaConfig.getString("acks")

    val enableIdempotence: Boolean =
      kafkaConfig.getBoolean("enable-idempotence")

    val retries: Int =
      kafkaConfig.getInt("retries")

    val maxInFlightRequests: Int =
      kafkaConfig.getInt("max-in-flight-requests")

    require(
      eventsPerSecond >= 1 && eventsPerSecond <= 1000000,
      "EVENTS_PER_SECOND must be between 1 and 1,000,000"
    )
  }

  // MongoDB Configuration
  object Mongo {

    private val mongoConfig = config.getConfig("mongo")

    val uri: String = mongoConfig.getString("uri")
    val database: String = mongoConfig.getString("database")

    val rawLogsCollection: String =
      mongoConfig.getString("collections.raw-logs")

    val metricsCollection: String =
      mongoConfig.getString("collections.metrics")
  }

  // Spark Checkpoint Configuration
  object Checkpoints {

    private val checkpointConfig = config.getConfig("checkpoints")

    val basePath: String = checkpointConfig.getString("base-path")
    val gateway: String = checkpointConfig.getString("gateway")
    val analytics: String = checkpointConfig.getString("analytics")
  }
}
