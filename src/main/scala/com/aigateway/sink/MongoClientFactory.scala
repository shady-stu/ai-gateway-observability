package com.aigateway.sink

import com.aigateway.config.AppConfig
import com.mongodb.MongoBulkWriteException
import com.mongodb.bulk.BulkWriteResult
import com.mongodb.client.{MongoClient, MongoClients, MongoDatabase}
import com.mongodb.client.model.{
  BulkWriteOptions,
  Filters,
  ReplaceOneModel,
  ReplaceOptions,
  WriteModel
}
import org.bson.Document

import scala.jdk.CollectionConverters._

object MongoClientFactory {

  private lazy val client: MongoClient =
    MongoClients.create(AppConfig.Mongo.uri)

  private lazy val database: MongoDatabase =
    client.getDatabase(AppConfig.Mongo.database)

  private val upsertOptions: ReplaceOptions =
    new ReplaceOptions().upsert(true)

  private val unorderedBulkOptions: BulkWriteOptions =
    new BulkWriteOptions().ordered(false)


  def bulkUpsert(
                  db: MongoDatabase,
                  collectionName: String,
                  docs: Seq[Document],
                  batchSize: Int
                ): Seq[BulkWriteResult] = {

    require(batchSize > 0, "batchSize must be greater than 0")
    if (docs.isEmpty) return Seq.empty

    val collection = db.getCollection(collectionName, classOf[Document])

    docs.grouped(batchSize).map { batch =>
      val operations = new java.util.ArrayList[WriteModel[Document]](batch.size)

      batch.foreach { doc =>
        val id = doc.get("_id")
        require(id != null, s"Missing _id in $collectionName")

        operations.add(
          new ReplaceOneModel[Document](
            Filters.eq("_id", id),
            doc,
            upsertOptions
          )
        )
      }

      collection.bulkWrite(operations, unorderedBulkOptions)
    }.toSeq
  }

  def bulkUpsert(
                  collectionName: String,
                  docs: Seq[Document],
                  batchSize: Int = 1000
                ): Seq[BulkWriteResult] =
    bulkUpsert(database, collectionName, docs, batchSize)

}