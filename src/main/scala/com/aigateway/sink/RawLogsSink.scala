package com.aigateway.sink

import com.aigateway.config.AppConfig
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, count, lit}
import org.apache.spark.sql.streaming.StreamingQuery
import org.bson.Document
import scala.jdk.CollectionConverters._

/** Writes Stream A's sanitized request rows to Atlas raw_request_logs. */
object RawLogsSink {
  private val collectionName = "raw_request_logs"
  private val checkpointPath = s"${AppConfig.Checkpoints.gateway}/stream-a-raw-logs"

  /** Adds a per-batch duplicate flag and starts the idempotent Mongo sink. */
  def start(cleanRows: DataFrame): StreamingQuery = {
    cleanRows.writeStream
      .queryName("stream-a-raw-request-logs")
      .option("checkpointLocation", checkpointPath)
      .foreachBatch { (batch: DataFrame, _: Long) =>
        val withDuplicateFlag = batch.withColumn(
          "is_possible_duplicate",
          count(lit(1)).over(Window.partitionBy(col("requestId"))) > 1
        )

        val docs = withDuplicateFlag.toLocalIterator().asScala.map(toDocument).toSeq
        if (docs.nonEmpty) MongoClientFactory.bulkUpsert(collectionName, docs)
      }
      .start()
  }

  private def toDocument(row: Row): Document = {
    val requestId = row.getAs[String]("requestId")
    require(requestId != null && requestId.trim.nonEmpty, "requestId must be present for Mongo _id")

    new Document("_id", requestId)
      .append("requestId", requestId)
      .append("timestamp", row.getAs[java.lang.Long]("timestamp"))
      .append("tenantId", row.getAs[String]("tenantId"))
      .append("clientId", row.getAs[String]("clientId"))
      .append("endpoint", row.getAs[String]("endpoint"))
      .append("model", row.getAs[String]("model"))
      .append("inputTokens", row.getAs[java.lang.Integer]("inputTokens"))
      .append("outputTokens", row.getAs[java.lang.Integer]("outputTokens"))
      .append("latencyMs", row.getAs[java.lang.Long]("latencyMs"))
      .append("statusCode", row.getAs[java.lang.Integer]("statusCode"))
      .append("user_email_hash", row.getAs[String]("user_email_hash"))
      .append("estimated_cost_usd", row.getAs[java.lang.Double]("estimated_cost_usd"))
      .append("is_possible_duplicate", row.getAs[java.lang.Boolean]("is_possible_duplicate"))
  }
}
