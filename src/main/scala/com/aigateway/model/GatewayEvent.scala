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
    clientId: String,
    endpoint: String,
    model: String,
    inputTokens: Int,
    outputTokens: Int,
    latencyMs: Long,
    statusCode: Int,
    userEmail: String
) {
  /** Compact JSON representation suitable for a Kafka record value. */
  def toJson: String =
    s"""{"requestId":${jsonString(requestId)},"timestamp":$timestamp,"tenantId":${jsonString(tenantId)},"clientId":${jsonString(clientId)},"endpoint":${jsonString(endpoint)},"model":${jsonString(model)},"inputTokens":$inputTokens,"outputTokens":$outputTokens,"latencyMs":$latencyMs,"statusCode":$statusCode,"user_email":${jsonString(userEmail)}}"""

  private def jsonString(value: String): String = {
    val escaped = new StringBuilder(value.length + 2)
    escaped.append('"')
    value.foreach {
      case '"'  => escaped.append("\\\"")
      case '\\' => escaped.append("\\\\")
      case '\b' => escaped.append("\\b")
      case '\f' => escaped.append("\\f")
      case '\n' => escaped.append("\\n")
      case '\r' => escaped.append("\\r")
      case '\t' => escaped.append("\\t")
      case character if character < ' ' =>
        escaped.append(f"\\u${character.toInt}%04x")
      case character => escaped.append(character)
    }
    escaped.append('"').toString
  }
}

object GatewayEvent {
  val schema: StructType = StructType(
    Seq(
      StructField("requestId", StringType, nullable = false),
      StructField("timestamp", LongType, nullable = false),
      StructField("tenantId", StringType, nullable = false),
      StructField("clientId", StringType, nullable = false),
      StructField("endpoint", StringType, nullable = false),
      StructField("model", StringType, nullable = false),
      StructField("inputTokens", IntegerType, nullable = false),
      StructField("outputTokens", IntegerType, nullable = false),
      StructField("latencyMs", LongType, nullable = false),
      StructField("statusCode", IntegerType, nullable = false),
      StructField("user_email", StringType, nullable = false)
    )
  )
}
