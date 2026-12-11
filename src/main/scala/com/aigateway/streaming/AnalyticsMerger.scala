package com.aigateway.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
 * Simple merger that combines Exact, HLL++, and CMS analytics
 * into one per-minute, per-tenant DataFrame for the dashboard.
 */
object AnalyticsMerger {

  private val JoinKeys = Seq("window_start", "window_end", "tenant_id")

  /**
   * One-step entry point: takes raw/normalized events and returns the unified DataFrame.
   */
  def mergeFromEvents(events: DataFrame): DataFrame = {
    val exact = buildExactMetrics(events)
    val hll = ProbabilisticSketches.buildClientUniqueness(events)
    val cms = ProbabilisticSketches.buildFrequencySketches(events)

    merge(exact, hll, cms)
  }

  /**
   * Computes exact per-minute, per-tenant metrics (requests, errors, tokens, latency).
   */
  def buildExactMetrics(events: DataFrame): DataFrame = {
    val normalized = SketchInputNormalizer.normalizeEvents(events)
    val watermarked = SketchInputNormalizer.applyWatermark(normalized)

    val inputTokensCol = if (watermarked.columns.contains("inputTokens")) col("inputTokens") else col("input_tokens")
    val outputTokensCol = if (watermarked.columns.contains("outputTokens")) col("outputTokens") else col("output_tokens")
    val latencyCol = if (watermarked.columns.contains("latencyMs")) col("latencyMs") else col("latency_ms")

    watermarked
      .groupBy(
        window(col("_sketch_event_time"), ProbabilisticSketches.Defaults.WindowDuration).as("window"),
        col("_sketch_tenant_id").as("tenant_id")
      )
      .agg(
        count(lit(1)).as("total_requests"),
        sum(when(col("_sketch_status_code").between(200, 299), 1L).otherwise(0L)).as("success_requests"),
        sum(when(col("_sketch_status_code").between(400, 499), 1L).otherwise(0L)).as("client_error_requests"),
        sum(when(col("_sketch_status_code") >= 500, 1L).otherwise(0L)).as("server_error_requests"),
        sum(inputTokensCol.cast("long")).as("total_input_tokens"),
        sum(outputTokensCol.cast("long")).as("total_output_tokens"),
        round(avg(latencyCol), 2).as("avg_latency_ms"),
        max(latencyCol).as("max_latency_ms")
      )
      .select(
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("tenant_id"),
        col("total_requests"),
        col("success_requests"),
        col("client_error_requests"),
        col("server_error_requests"),
        round((col("client_error_requests") + col("server_error_requests")) / col("total_requests"), 4).as("error_rate"),
        col("total_input_tokens"),
        col("total_output_tokens"),
        (col("total_input_tokens") + col("total_output_tokens")).as("total_tokens"),
        col("avg_latency_ms"),
        col("max_latency_ms")
      )
  }

  /**
   * Merges pre-computed Exact, HLL++, and CMS DataFrames on (window_start, window_end, tenant_id).
   */
  def merge(
             exactMetrics: DataFrame,
             hllClientMetrics: DataFrame,
             frequencyMetrics: DataFrame
           ): DataFrame = {
    // Roll up HLL++ from (window, tenant, model) to (window, tenant)
    val hllByTenant = hllClientMetrics
      .groupBy("window_start", "window_end", "tenant_id")
      .agg(
        count("model").cast("int").as("active_models_count"),
        collect_list(struct(col("model"), col("estimated_unique_clients"))).as("unique_clients_by_model")
      )

    exactMetrics
      .join(hllByTenant, JoinKeys, "full_outer")
      .join(frequencyMetrics, JoinKeys, "full_outer")
      .na.fill(0L, Seq(
        "total_requests", "success_requests", "client_error_requests", "server_error_requests",
        "total_input_tokens", "total_output_tokens", "total_tokens", "max_latency_ms",
        "model_item_count", "endpoint_item_count"
      ))
      .na.fill(0.0, Seq("error_rate", "avg_latency_ms"))
      .na.fill(0, Seq("active_models_count"))
  }
}