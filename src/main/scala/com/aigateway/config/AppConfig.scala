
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

  // ENG-402 realistic generator configuration (producer only; this object
  // is only initialised when the producer accesses it).
  object Generator {
    private val genConfig = config.getConfig("kafka.generator")

    val status200Percent: Double = genConfig.getDouble("status-200-percent")
    val status400Percent: Double = genConfig.getDouble("status-400-percent")
    val status401Percent: Double = genConfig.getDouble("status-401-percent")
    val status429Percent: Double = genConfig.getDouble("status-429-percent")
    val status500Percent: Double = genConfig.getDouble("status-500-percent")
    val status503Percent: Double = genConfig.getDouble("status-503-percent")
    val status504Percent: Double = genConfig.getDouble("status-504-percent")

    val paretoEnabled: Boolean = genConfig.getBoolean("pareto-enabled")
    val paretoAlpha: Double = genConfig.getDouble("pareto-alpha")

    // Cardinality stress knobs for sketch evaluation experiments.
    // Defaults preserve the original demo populations (2 clients/tenant,
    // one endpoint per model).
    val clientsPerTenant: Int = genConfig.getInt("clients-per-tenant")
    val multiEndpoint: Boolean = genConfig.getBoolean("multi-endpoint")

    val spikeIntervalSeconds: Long = genConfig.getLong("spike-interval-seconds")
    val spikeDurationSeconds: Long = genConfig.getLong("spike-duration-seconds")
    val spikeEps: Int = genConfig.getInt("spike-eps")

    val dipIntervalSeconds: Long = genConfig.getLong("dip-interval-seconds")
    val dipDurationSeconds: Long = genConfig.getLong("dip-duration-seconds")
    val dipEps: Int = genConfig.getInt("dip-eps")

    val duplicatePercent: Double = genConfig.getDouble("duplicate-percent")
    val outOfOrderPercent: Double = genConfig.getDouble("out-of-order-percent")
    val outOfOrderDelayMinMs: Long = genConfig.getLong("out-of-order-delay-min-ms")
    val outOfOrderDelayMaxMs: Long = genConfig.getLong("out-of-order-delay-max-ms")
    val delayQueueMaxSize: Int = genConfig.getInt("delay-queue-max-size")
    val malformedPercent: Double = genConfig.getDouble("malformed-percent")

    private val statusPercents = Seq(
      status200Percent, status400Percent, status401Percent, status429Percent,
      status500Percent, status503Percent, status504Percent)

    require(
      statusPercents.forall(p => p >= 0.0 && p <= 100.0),
      "generator status percentages must each be between 0 and 100")
    require(
      java.lang.Math.abs(statusPercents.sum - 100.0) < 1e-6,
      s"generator status percentages must sum to 100, got ${statusPercents.sum}")
    require(paretoAlpha > 0.0, "GEN_PARETO_ALPHA must be > 0")
    require(
      clientsPerTenant >= 1 && clientsPerTenant <= 100000,
      "GEN_CLIENTS_PER_TENANT must be between 1 and 100000")
    require(
      spikeIntervalSeconds >= 0 && spikeDurationSeconds >= 0 &&
        spikeDurationSeconds <= spikeIntervalSeconds,
      "spike duration must be >= 0 and <= spike interval")
    require(
      spikeEps >= 0 && spikeEps <= 5000,
      "GEN_SPIKE_EPS must be between 0 and 5000")
    require(
      spikeIntervalSeconds == 0 || spikeDurationSeconds == 0 || spikeEps >= 1,
      "GEN_SPIKE_EPS must be >= 1 when spikes are enabled")
    require(
      dipIntervalSeconds >= 0 && dipDurationSeconds >= 0 &&
        dipDurationSeconds <= dipIntervalSeconds,
      "dip duration must be >= 0 and <= dip interval")
    require(dipEps >= 0, "GEN_DIP_EPS must be >= 0 (0 pauses generation during dips)")
    require(
      duplicatePercent >= 0.0 && duplicatePercent <= 100.0,
      "GEN_DUPLICATE_PERCENT must be between 0 and 100")
    require(
      outOfOrderPercent >= 0.0 && outOfOrderPercent <= 100.0,
      "GEN_OUT_OF_ORDER_PERCENT must be between 0 and 100")
    require(
      malformedPercent >= 0.0 && malformedPercent <= 100.0,
      "GEN_MALFORMED_PERCENT must be between 0 and 100")
    require(
      outOfOrderDelayMinMs >= 0 && outOfOrderDelayMaxMs >= outOfOrderDelayMinMs &&
        outOfOrderDelayMaxMs <= 300000,
      "out-of-order delay range must satisfy 0 <= min <= max <= 300000")
    require(delayQueueMaxSize >= 1, "GEN_DELAY_QUEUE_MAX_SIZE must be >= 1")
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
