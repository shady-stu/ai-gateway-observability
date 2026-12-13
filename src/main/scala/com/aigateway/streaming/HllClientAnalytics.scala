package com.aigateway.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** HLL++ analytics: distinct clients per minute, tenant, and model. */
private[streaming] object HllClientAnalytics {

  private val GroupColumns = Seq(
    "window_start",
    "window_end",
    "tenant_id",
    "model"
  )

  def buildClientUniqueness(
      events: DataFrame,
      relativeError: Double,
      alreadyWatermarked: Boolean = false
  ): DataFrame = {
    require(events != null, "Events DataFrame cannot be null")
    require(
      relativeError > 0.0 && relativeError < 1.0,
      "HLL relative error must be between 0 and 1"
    )

    val watermarked =
      if (alreadyWatermarked) events
      else SketchInputNormalizer.applyWatermark(
        SketchInputNormalizer.normalizeEvents(events))

    val aggregated = watermarked
      .groupBy(
        window(
          col("_sketch_event_time"),
          ProbabilisticSketches.Defaults.WindowDuration
        ).as("window"),
        col("_sketch_tenant_id").as("tenant_id"),
        col("_sketch_model").as("model")
      )
      .agg(
        approx_count_distinct(
          col("_sketch_client_id"),
          relativeError
        ).as("estimated_unique_clients")
      )

    // Flatten Spark's window struct before selecting the four output keys.
    val flattened = aggregated.select(
      col("window.start").as("window_start"),
      col("window.end").as("window_end"),
      col("tenant_id"),
      col("model"),
      col("estimated_unique_clients")
    )

    flattened.select(
      (GroupColumns.map(col) ++ Seq(col("estimated_unique_clients"))): _*
    )
  }
}
