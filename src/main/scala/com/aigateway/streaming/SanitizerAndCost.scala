package com.aigateway.streaming

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions.{col, length, lit, lower, round, sha2, trim, when}

/** Validates parsed gateway rows, removes raw email PII, and estimates token cost. */
object SanitizerAndCost {
  private final case class TokenRates(inputUsdPerMillion: Double, outputUsdPerMillion: Double)

  // Reference estimates in USD per 1M tokens; update these values as the project pricing changes.
  private val ratesByModel = Map(
    "gpt-4o-mini" -> TokenRates(0.15, 0.60),
    "gpt-4o" -> TokenRates(2.50, 10.00),
    "gpt-4.1-mini" -> TokenRates(0.40, 1.60),
    "gpt-4.1" -> TokenRates(2.00, 8.00),
    "claude-3-5-sonnet" -> TokenRates(3.00, 15.00),
    "claude-3-haiku" -> TokenRates(0.25, 1.25),
    "text-embedding-3-small" -> TokenRates(0.02, 0.00),
    "text-embedding-3-large" -> TokenRates(0.13, 0.00)
  )

  // Unknown models use the higher chat-model reference rate rather than silently costing $0.
  private val fallbackRates = TokenRates(3.00, 15.00)

  def transform(df: DataFrame): DataFrame = {
    val requiredTextColumns = Seq(
      "requestId",
      "tenantId",
      "clientId",
      "endpoint",
      "model",
      "user_email"
    )

    val validText = requiredTextColumns
      .map(name => col(name).isNotNull && length(trim(col(name))) > 0)
      .reduce(_ && _)

    val validRow = validText &&
      col("timestamp").isNotNull && col("timestamp") > 0L &&
      col("inputTokens").isNotNull && col("inputTokens") >= 0 &&
      col("outputTokens").isNotNull && col("outputTokens") >= 0 &&
      col("latencyMs").isNotNull && col("latencyMs") >= 0L &&
      col("statusCode").isNotNull && col("statusCode").between(100, 599)

    val valid = df.filter(validRow)

    val normalizedModel = lower(trim(col("model")))
    val inputRate = rateColumn(normalizedModel, _.inputUsdPerMillion)
    val outputRate = rateColumn(normalizedModel, _.outputUsdPerMillion)

    val inputCost = col("inputTokens").cast("double") * inputRate / lit(1000000.0)
    val outputCost = col("outputTokens").cast("double") * outputRate / lit(1000000.0)

    valid
      .withColumn("user_email_hash", sha2(lower(trim(col("user_email"))), 256))
      .drop("user_email")
      .withColumn("estimated_cost_usd", round(inputCost + outputCost, 10))
  }

  private def rateColumn(model: Column, selectRate: TokenRates => Double): Column =
    ratesByModel.foldLeft(lit(selectRate(fallbackRates))) {
      case (otherwise, (modelName, rates)) =>
        when(model === lit(modelName), lit(selectRate(rates))).otherwise(otherwise)
    }
}
