package com.aigateway.streaming

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StringType

/**
 * Resolves GatewayEvent/normalized column names and prepares shared columns
 * used by HLL++ and CMS analytics.
 */
private[streaming] object SketchInputNormalizer {

  /**
   * Accepts either the GatewayEvent names:
   * timestamp, tenantId, clientId, model, endpoint, statusCode
   *
   * Or normalized names:
   * event_time, tenant_id, client_id, model, endpoint, status_code.
   *
   * GatewayEvent.timestamp is Unix epoch milliseconds.
   */
  def normalizeEvents(events: DataFrame): DataFrame = {
    require(events != null, "Events DataFrame cannot be null")

    val tenantSource =
      resolveColumn(events, "tenant", "tenant_id", "tenantId")
    val clientSource =
      resolveColumn(events, "client", "client_id", "clientId")
    val modelSource =
      resolveColumn(events, "model", "model")
    val endpointSource =
      resolveColumn(events, "endpoint", "endpoint")
    val statusSource =
      resolveColumn(events, "status code", "status_code", "statusCode")

    val eventTime =
      if (events.columns.contains("event_time")) {
        col("event_time").cast("timestamp")
      } else {
        timestamp_millis(
          col(resolveColumn(events, "timestamp", "timestamp")).cast("long")
        )
      }

    events
      .withColumn("_sketch_event_time", eventTime)
      .withColumn("_sketch_tenant_id", cleanString(col(tenantSource)))
      .withColumn("_sketch_client_id", cleanString(col(clientSource)))
      .withColumn("_sketch_model", cleanString(col(modelSource)))
      .withColumn("_sketch_endpoint", cleanString(col(endpointSource)))
      .withColumn("_sketch_status_code", col(statusSource).cast("int"))
      .filter(
        col("_sketch_event_time").isNotNull &&
          col("_sketch_tenant_id").isNotNull &&
          col("_sketch_model").isNotNull
      )
  }

  /** Adds the event-time watermark only when the input is streaming. */
  def applyWatermark(events: DataFrame): DataFrame = {
    if (events.isStreaming) {
      events.withWatermark(
        "_sketch_event_time",
        ProbabilisticSketches.Defaults.WatermarkDelay
      )
    } else {
      events
    }
  }

  private def cleanString(value: Column): Column = {
    val normalized = trim(value.cast(StringType))
    when(length(normalized) > 0, normalized)
      .otherwise(lit(null).cast(StringType))
  }

  private def resolveColumn(
      df: DataFrame,
      description: String,
      candidates: String*
  ): String = {
    candidates
      .find(df.columns.contains)
      .getOrElse {
        throw new IllegalArgumentException(
          s"Missing $description column. Expected one of: ${candidates.mkString(", ")}"
        )
      }
  }
}
