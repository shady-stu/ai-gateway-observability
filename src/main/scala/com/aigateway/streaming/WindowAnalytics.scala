
package com.aigateway.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object WindowAnalytics {
  /**
   * Calculates exact one-minute analytics grouped by tenant and model.
   *
   * Expected events columns:
   * requestId, timestamp, tenantId, clientId, endpoint,
   * model, inputTokens, outputTokens, latencyMs,
   * statusCode, user_email
   *
   * Expected pricing columns:
   * model, input_price_per_1m, output_price_per_1m
   *
   * Prices are expressed per one million tokens.
   */
  def aggregate(events: DataFrame, modelPricing: DataFrame): DataFrame = {

    // 1. Normalize event fields and convert epoch milliseconds.
    val normalizedEvents = events
      .withColumn(
        "event_time",
        to_timestamp(col("timestamp") / 1000.0)
      )
      .withColumnRenamed("tenantId", "tenant_id")
      .withColumnRenamed("inputTokens", "input_tokens")
      .withColumnRenamed("outputTokens", "output_tokens")
      .withColumnRenamed("latencyMs", "latency_ms")
      .withColumnRenamed("statusCode", "status_code")

    // 2. Attach the static pricing table.
    // Each model must have a matching pricing entry.
    val eventsWithPricing = normalizedEvents
      .join(
        broadcast(modelPricing),
        Seq("model"),
        "inner"
      )

    // 3. Calculate the estimated cost of each request.
    val eventsWithCost = eventsWithPricing.withColumn(
      "request_cost",
      (
        col("input_tokens") * col("input_price_per_1m") +
          col("output_tokens") * col("output_price_per_1m")
        ) / lit(1000000.0)
    )

    // 4. Apply watermark and calculate exact windowed metrics.
    val aggregated = eventsWithCost
      .withWatermark("event_time", "2 minutes")
      .groupBy(
        window(col("event_time"), "1 minute"),
        col("tenant_id"),
        col("model")
      )
      .agg(
        count(lit(1)).as("request_count"),

        avg(col("latency_ms"))
          .as("avg_latency_ms"),

        sum(
          when(col("status_code") >= 400, 1L)
            .otherwise(0L)
        ).as("error_count"),

        sum(
          col("input_tokens") + col("output_tokens")
        ).as("total_tokens"),

        sum(col("request_cost"))
          .as("total_cost")
      )

    // 5. Flatten the window struct into start/end columns.
    aggregated.select(
      col("window.start").as("window_start"),
      col("window.end").as("window_end"),
      col("tenant_id"),
      col("model"),
      col("request_count"),
      col("avg_latency_ms"),
      col("error_count"),
      col("total_tokens"),
      col("total_cost")
    )
  }
}
