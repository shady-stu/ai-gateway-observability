
package com.aigateway.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
 * Combines Exact, HLL++, and CMS analytics
 * into one record per tenant, model, and one-minute window.
 */
object AnalyticsMerger {

  private val JoinKeys = Seq(
    "window_start",
    "window_end",
    "tenant_id",
    "model"
  )

  /**
   * Builds all three analytics branches from the same events.
   */
  def mergeFromEvents(events: DataFrame): DataFrame = {
    // Deduplicate once, before the branch split, so exact, HLL and CMS all
    // see exactly the same population. Stream A does not use this path.
    // The single upstream watermark is threaded to the branches via
    // alreadyWatermarked=true: Spark 4.3 disallows redefining a watermark
    // downstream of a stateful operator (the dedup), so branches must not
    // apply their own watermark again on this lineage.
    val deduplicated = deduplicateByRequestId(events)
    val exact = buildExactMetrics(deduplicated, alreadyWatermarked = true)
    val hll = ProbabilisticSketches.buildClientUniqueness(
      deduplicated, alreadyWatermarked = true)
    val cms = ProbabilisticSketches.buildFrequencySketches(
      deduplicated, alreadyWatermarked = true)

    merge(exact, hll, cms)
  }


  private def deduplicateByRequestId(events: DataFrame): DataFrame = {
    val normalized = SketchInputNormalizer.normalizeEvents(events)
    val watermarked = SketchInputNormalizer.applyWatermark(normalized)
    watermarked.dropDuplicates(Seq("requestId", "_sketch_event_time"))
  }

  /**
   * Exact metrics per tenant, model, and minute.
   */
  def buildExactMetrics(
      events: DataFrame,
      alreadyWatermarked: Boolean = false
  ): DataFrame = {
    // alreadyWatermarked inputs arrive normalized + watermarked + deduped
    // from mergeFromEvents; re-normalizing would recreate _sketch_event_time
    // as a new attribute and orphan the upstream watermark.
    val watermarked =
      if (alreadyWatermarked) events
      else SketchInputNormalizer.applyWatermark(
        SketchInputNormalizer.normalizeEvents(events))

    val inputTokensCol =
      if (watermarked.columns.contains("inputTokens")) col("inputTokens")
      else col("input_tokens")

    val outputTokensCol =
      if (watermarked.columns.contains("outputTokens")) col("outputTokens")
      else col("output_tokens")

    val latencyCol =
      if (watermarked.columns.contains("latencyMs")) col("latencyMs")
      else col("latency_ms")

    watermarked
      .groupBy(
        window(
          col("_sketch_event_time"),
          ProbabilisticSketches.Defaults.WindowDuration
        ).as("window"),
        col("_sketch_tenant_id").as("tenant_id"),
        col("_sketch_model").as("model")
      )
      .agg(
        count(lit(1)).as("total_requests"),

        sum(
          when(col("_sketch_status_code").between(200, 299), 1L)
            .otherwise(0L)
        ).as("success_requests"),

        sum(
          when(col("_sketch_status_code").between(400, 499), 1L)
            .otherwise(0L)
        ).as("client_error_requests"),

        sum(
          when(col("_sketch_status_code") >= 500, 1L)
            .otherwise(0L)
        ).as("server_error_requests"),

        sum(inputTokensCol.cast("long")).as("total_input_tokens"),
        sum(outputTokensCol.cast("long")).as("total_output_tokens"),
        sum(col("estimated_cost_usd")).as("total_cost"),

        round(avg(latencyCol), 2).as("avg_latency_ms"),
        max(latencyCol).as("max_latency_ms")
      )
      .select(
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("tenant_id"),
        col("model"),
        col("total_requests"),
        col("success_requests"),
        col("client_error_requests"),
        col("server_error_requests"),
        round(
          (
            col("client_error_requests") +
              col("server_error_requests")
            ) / col("total_requests"),
          4
        ).as("error_rate"),
        col("total_input_tokens"),
        col("total_output_tokens"),
        (
          col("total_input_tokens") +
            col("total_output_tokens")
          ).as("total_tokens"),
        col("total_cost"),
        col("avg_latency_ms"),
        col("max_latency_ms")
      )
  }

  /**
   * Merges the three branches using the shared four grouping keys.
   */
  def merge(
             exactMetrics: DataFrame,
             hllClientMetrics: DataFrame,
             frequencyMetrics: DataFrame
           ): DataFrame = {


    exactMetrics
      .join(hllClientMetrics, JoinKeys, "inner")
      .join(frequencyMetrics, JoinKeys, "inner")
      .na.fill(
        0L,
        Seq(
          "total_requests",
          "success_requests",
          "client_error_requests",
          "server_error_requests",
          "total_input_tokens",
          "total_output_tokens",
          "total_tokens",
          "max_latency_ms",
          "endpoint_item_count"
        )
      )
      .na.fill(
        0.0,
        Seq("error_rate", "avg_latency_ms", "total_cost")
      )
      .na.fill(
        0L,
        Seq("estimated_unique_clients")
      )
  }
}
