package com.aigateway.model

import java.sql.Timestamp

/**
 * Canonical contract for Stream B documents in MongoDB `minute_usage_metrics`.
 *
 * Field names, order, and types mirror the merged DataFrame produced by
 * `AnalyticsMerger` (AnalyticsMerger.scala) as serialized by `MetricsSink`
 * (MetricsSink.scala:53-77,83-149):
 *   Long -> BSON int64, Double -> BSON double,
 *   java.sql.Timestamp -> BSON datetime (sink converts via getTime),
 *   Array[Byte] -> BSON binary, Seq[TopEndpoint] -> BSON array of documents.
 * `_id` is synthesized by the sink as "<tenant_id>_<model>_<window_start>".
 * This is a contract only; the sink does not currently construct it.
 * Note: case-class equality for `cms_endpoint_bytes` is reference equality
 * (standard Array[Byte] caveat) -- compare contents explicitly if needed.
 */
final case class MinuteUsageMetric(
    _id: String,
    window_start: Timestamp,
    window_end: Timestamp,
    tenant_id: String,
    model: String,
    total_requests: Long,
    success_requests: Long,
    client_error_requests: Long,
    server_error_requests: Long,
    error_rate: Double,
    total_input_tokens: Long,
    total_output_tokens: Long,
    total_tokens: Long,
    total_cost: Double,
    avg_latency_ms: Double,
    max_latency_ms: Long,
    estimated_unique_clients: Long,
    endpoint_item_count: Long,
    cms_endpoint_bytes: Array[Byte],
    top_endpoints: Seq[MinuteUsageMetric.TopEndpoint]
)

object MinuteUsageMetric {
  /** One entry of `top_endpoints`; mirrors the ranking UDF output schema. */
  final case class TopEndpoint(
      rank: Int,
      endpoint: String,
      estimated_requests: Long
  )
}
