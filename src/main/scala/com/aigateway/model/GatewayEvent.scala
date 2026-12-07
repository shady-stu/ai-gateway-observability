package com.aigateway.model

import org.apache.spark.sql.types.{IntegerType, LongType, StringType, StructField, StructType}

/**
 * Shared Kafka event contract for AI gateway request usage.
 *
 * `timestamp` is Unix epoch time in milliseconds. Keep the JSON property names
 * aligned with `schema` so producers and Spark consumers can share this model.
 */
final case class GatewayEvent(
    requestId: String,
    timestamp: Long,
    tenantId: String,
    model: String,
    inputTokens: Int,
    outputTokens: Int,
    latencyMs: Long,
    statusCode: Int
)

object GatewayEvent {
  val schema: StructType = StructType(
    Seq(
      StructField("requestId", StringType, nullable = false),
      StructField("timestamp", LongType, nullable = false),
      StructField("tenantId", StringType, nullable = false),
      StructField("model", StringType, nullable = false),
      StructField("inputTokens", IntegerType, nullable = false),
      StructField("outputTokens", IntegerType, nullable = false),
      StructField("latencyMs", LongType, nullable = false),
      StructField("statusCode", IntegerType, nullable = false)
    )
  )
}
