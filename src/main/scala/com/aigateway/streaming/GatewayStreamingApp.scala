package com.aigateway.streaming

import com.aigateway.config.AppConfig
import com.aigateway.sink.{MetricsSink, MongoClientFactory, RawLogsSink}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQuery

/** Thin Structured Streaming entrypoint: wires the existing source,
  * sanitization, sinks, checkpoints, and query lifecycle.
  */
object GatewayStreamingApp {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ai-gateway-observability")
      // FrequencyAnalytics' ranking UDF (existing team code) uses the legacy
      // untyped Scala UDF API with an explicit output schema, which Spark 4.x
      // rejects by default ([UNTYPED_SCALA_UDF]). Enable the legacy behaviour
      // here instead of modifying that component.
      .config("spark.sql.legacy.allowUntypedScalaUDF", "true")
      // Single 2-core worker: Spark's default 200 shuffle partitions made
      // every micro-batch take many minutes of near-empty tasks (verified
      // in driver logs). 16 partitions match the tiny local cluster.
      .config("spark.sql.shuffle.partitions", "16")
      .getOrCreate()

    var rawLogsQuery: StreamingQuery = null
    var metricsQuery: StreamingQuery = null

    try {
      val parsed = KafkaSource.readAndParse(spark)
      val clean = SanitizerAndCost.transform(parsed)

      // Stream A: sanitized raw logs -> raw_request_logs
      // (checkpoint managed inside RawLogsSink).
      rawLogsQuery = RawLogsSink.start(clean)

      // Stream B: exact + HLL++ + CMS merged metrics
      // -> minute_usage_metrics, under the analytics checkpoint path.
      val merged = AnalyticsMerger.mergeFromEvents(clean)
      metricsQuery = MetricsSink.start(
        merged,
        s"${AppConfig.Checkpoints.analytics}/stream-b-metrics"
      )

      // Block until any query terminates; a failure in either
      // query surfaces here as an exception.
      spark.streams.awaitAnyTermination()
    } finally {
      Option(rawLogsQuery).foreach(_.stop())
      Option(metricsQuery).foreach(_.stop())
      try MongoClientFactory.close()
      catch { case _: Throwable => () }
      spark.stop()
    }
  }
}
