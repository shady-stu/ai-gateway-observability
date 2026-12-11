package com.aigateway.sink

import com.aigateway.config.AppConfig
import com.mongodb.client.{MongoClient, MongoClients}
import com.mongodb.client.model.{
  BulkWriteOptions,
  Filters,
  ReplaceOneModel,
  ReplaceOptions,
  WriteModel
}
import org.bson.Document

import scala.jdk.CollectionConverters._

/**
 * Shared MongoDB Atlas client and idempotent bulk-upsert operations.
 *
 * Used by:
 * - MetricsSink.scala  -> minute_usage_metrics
 * - RawLogsSink.scala  -> raw_request_logs
 *
 * Both sinks use deterministic document IDs to ensure
 * idempotent writes during Spark batch retries.
 */
object MongoClientFactory {

  // --------------------------------------------------
  // MongoDB Atlas Configuration
  // --------------------------------------------------

  private val atlasUri = AppConfig.Mongo.uri

  require(
    atlasUri != null &&
      atlasUri.startsWith("mongodb+srv://"),
    "MONGO_URI must be a valid MongoDB Atlas SRV connection string"
  )

  // --------------------------------------------------
  // Shared MongoDB Client
  // --------------------------------------------------

  private lazy val client: MongoClient =
    MongoClients.create(atlasUri)

  private lazy val database =
    client.getDatabase(AppConfig.Mongo.database)

  // --------------------------------------------------
  // Bulk Write Configuration
  // --------------------------------------------------

  private val replaceOptions =
    new ReplaceOptions().upsert(true)

  private val bulkWriteOptions =
    new BulkWriteOptions().ordered(false)

  // --------------------------------------------------
  // Bulk Upsert Operation
  // --------------------------------------------------

  /**
   * Inserts or replaces MongoDB documents using their
   * deterministic _id values.
   *
   * Existing documents are replaced.
   * Missing documents are inserted.
   *
   * Unordered bulk writes allow MongoDB to execute
   * independent operations without preserving their order.
   *
   * @param collectionName target MongoDB collection
   * @param docs           documents containing deterministic _id values
   */
  def bulkUpsert(
                  collectionName: String,
                  docs: Seq[Document]
                ): Unit = {

    require(
      collectionName != null &&
        collectionName.trim.nonEmpty,
      "collectionName must not be empty"
    )

    if (docs.nonEmpty) {

      val operations =
        new java.util.ArrayList[WriteModel[Document]](docs.size)

      docs.foreach { doc =>

        require(
          doc != null,
          s"Null MongoDB document found in $collectionName"
        )

        val id = doc.get("_id")

        require(
          id != null,
          s"Every MongoDB document must have a deterministic _id: $collectionName"
        )

        operations.add(
          new ReplaceOneModel[Document](
            Filters.eq("_id", id),
            doc,
            replaceOptions
          )
        )
      }

      database
        .getCollection(collectionName, classOf[Document])
        .bulkWrite(
          operations,
          bulkWriteOptions
        )
    }
  }

  // --------------------------------------------------
  // Resource Management
  // --------------------------------------------------

  /**
   * Closes the shared MongoDB client.
   *
   * Should be called during application shutdown,
   * not after every Spark micro-batch or partition.
   */
  def close(): Unit = {
    client.close()
  }
}