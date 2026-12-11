package com.aigateway.sink

import com.aigateway.config.AppConfig
import com.mongodb.client.{MongoClient, MongoClients}
import com.mongodb.client.model.{BulkWriteOptions, Filters, ReplaceOneModel, ReplaceOptions}
import org.bson.Document

import scala.jdk.CollectionConverters._

/** Shared MongoDB Atlas client and idempotent bulk-upsert operation. */
object MongoClientFactory {
  private val atlasUri = AppConfig.Mongo.uri
  require(
    atlasUri.startsWith("mongodb+srv://"),
    "MONGO_URI must be a MongoDB Atlas SRV connection string (mongodb+srv://...)"
  )

  private lazy val client: MongoClient = MongoClients.create(atlasUri)

  def bulkUpsert(collectionName: String, docs: Seq[Document]): Unit = {
    require(collectionName != null && collectionName.trim.nonEmpty, "collectionName must not be empty")
    if (docs.nonEmpty) {
      val replacements = docs.map { doc =>
        val id = doc.get("_id")
        require(id != null, "Every Mongo document must have a deterministic _id")
        new ReplaceOneModel[Document](
          Filters.eq("_id", id),
          doc,
          new ReplaceOptions().upsert(true)
        )
      }

      client
        .getDatabase(AppConfig.Mongo.database)
        .getCollection(collectionName, classOf[Document])
        .bulkWrite(replacements.asJava, new BulkWriteOptions().ordered(false))
    }
  }

  def close(): Unit = {
    if (client != null) client.close()
  }
}
