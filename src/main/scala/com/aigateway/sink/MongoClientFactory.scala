package com.aigateway.sink

import com.aigateway.config.AppConfig
import com.mongodb.client.{MongoClient, MongoClients, MongoDatabase}
import com.mongodb.client.model.{
  BulkWriteOptions,
  Filters,
  Indexes,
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

  private lazy val database = {
    val db = client.getDatabase(AppConfig.Mongo.database)
    ensureIndexes(db)
    db
  }

  /**
   * Query indexes for the analytics access patterns (the deterministic
   * _id indexes already serve the bulk upserts):
   *  - raw_request_logs: latest logs per tenant.
   *  - minute_usage_metrics: per tenant+model metrics over time windows.
   * createIndex is idempotent, so this is a no-op after the first startup.
   */
  private def ensureIndexes(db: MongoDatabase): Unit = {
    db.getCollection(AppConfig.Mongo.rawLogsCollection)
      .createIndex(
        Indexes.compoundIndex(
          Indexes.ascending("tenantId"),
          Indexes.descending("timestamp")
        )
      )

    db.getCollection(AppConfig.Mongo.metricsCollection)
      .createIndex(
        Indexes.compoundIndex(
          Indexes.ascending("tenant_id"),
          Indexes.ascending("model"),
          Indexes.descending("window_start")
        )
      )
  }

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