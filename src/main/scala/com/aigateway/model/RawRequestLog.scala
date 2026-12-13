package com.aigateway.model

/**
 * Canonical contract for Stream A documents in MongoDB `raw_request_logs`.
 *
 * Field names and types mirror exactly what `RawLogsSink` writes
 * (RawLogsSink.scala:37-50) and therefore the stored BSON shapes:
 * Long -> int64, Int -> int32, Double -> double, Boolean -> boolean.
 * `timestamp` is epoch milliseconds (Long), as written by the sink.
 * This is a contract only; the sink does not currently construct it.
 */
final case class RawRequestLog(
    _id: String,
    requestId: String,
    timestamp: Long,
    tenantId: String,
    clientId: String,
    endpoint: String,
    model: String,
    inputTokens: Int,
    outputTokens: Int,
    latencyMs: Long,
    statusCode: Int,
    user_email_hash: String,
    estimated_cost_usd: Double,
    is_possible_duplicate: Boolean
)
