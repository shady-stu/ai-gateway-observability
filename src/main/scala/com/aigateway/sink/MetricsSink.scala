
package com.aigateway.sink

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.streaming.StreamingQuery
import com.aigateway.config.AppConfig
import org.bson.Document

import java.sql.Timestamp
import scala.jdk.CollectionConverters._

/**
 * Persists merged Exact, HLL++, and CMS analytics
 * into MongoDB's minute_usage_metrics collection.
 */
object MetricsSink {

  private val CollectionName = AppConfig.Mongo.metricsCollection
  def start(
             mergedMetrics: DataFrame,
             checkpointLocation: String
           ): StreamingQuery = {

    require(
      checkpointLocation != null && checkpointLocation.trim.nonEmpty,
      "Stream B checkpoint location must not be empty"
    )

    mergedMetrics.writeStream
      .outputMode("append")
      .option("checkpointLocation", checkpointLocation)
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        val documents = batch.collect().iterator
          .map(toMongoDocument)
          .toSeq

        if (documents.nonEmpty) {
          MongoClientFactory.bulkUpsert(
            CollectionName,
            documents
          )
          ()
        }

        ()
      }
      .start()
  }

  /**
   * Converts one merged analytics row into a MongoDB document.
   */
  private def toMongoDocument(row: Row): Document = {

    val tenantId = row.getAs[String]("tenant_id")
    val model = row.getAs[String]("model")
    val windowStart = row.getAs[Timestamp]("window_start")

    require(tenantId != null, "Missing tenant_id in metrics row")
    require(model != null, "Missing model in metrics row")
    require(windowStart != null, "Missing window_start in metrics row")

    val id = s"${tenantId}_${model}_${windowStart}"

    val document = new Document("_id", id)

    row.schema.fieldNames.foreach { fieldName =>
      if (fieldName != "_id") {
        document.append(
          fieldName,
          toMongoValue(row.getAs[Any](fieldName))
        )
      }
    }

    document
  }

  /**
   * Converts Spark values into BSON-compatible Java values.
   * Handles nested rows, arrays, collections, timestamps, and decimals.
   */
  private def toMongoValue(value: Any): AnyRef = value match {

    case null =>
      null

    case row: Row =>
      val nestedDocument = new Document()

      row.schema.fieldNames.foreach { fieldName =>
        nestedDocument.append(
          fieldName,
          toMongoValue(row.getAs[Any](fieldName))
        )
      }

      nestedDocument

    case timestamp: Timestamp =>
      new java.util.Date(timestamp.getTime)

    case decimal: BigDecimal =>
      decimal.bigDecimal

    case decimal: java.math.BigDecimal =>
      decimal

    case bytes: Array[Byte] =>
      bytes

    case values: scala.collection.Iterable[_] =>
      values.iterator.map(toMongoValue).toList.asJava

    case values: Array[_] =>
      values.iterator.map(toMongoValue).toList.asJava

    case values: scala.collection.Map[_, _] =>
      val javaMap = new java.util.LinkedHashMap[String, AnyRef]()

      values.foreach { case (key, entryValue) =>
        javaMap.put(key.toString, toMongoValue(entryValue))
      }

      javaMap

    case value: java.util.Map[_, _] =>
      val javaMap = new java.util.LinkedHashMap[String, AnyRef]()

      value.asScala.foreach { case (key, entryValue) =>
        javaMap.put(key.toString, toMongoValue(entryValue))
      }

      javaMap

    case value: java.lang.Number =>
      value

    case value: java.lang.Boolean =>
      value

    case value: String =>
      value

    case value =>
      throw new IllegalArgumentException(
        s"Unsupported MongoDB value type: ${value.getClass.getName}"
      )
  }
}
