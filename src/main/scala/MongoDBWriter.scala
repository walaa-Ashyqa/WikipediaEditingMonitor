
import com.mongodb.client.MongoClients
import com.mongodb.client.model.{
  Filters,
  IndexOptions,
  Indexes,
  ReplaceOptions
}

import org.bson.Document
import org.apache.spark.sql.{DataFrame, Row}

import java.sql.Timestamp
import java.util.Date

object MongoDBWriter {

  private val MONGO_URI = "mongodb://127.0.0.1:27017"
  private val DATABASE_NAME = "WikipediaMonitor"
  private val COLLECTION_NAME = "minute_statistics"

  // ==================================================
  // 1. INITIALIZE MONGODB
  // ==================================================

  def initialize(): Unit = {

    val client = MongoClients.create(MONGO_URI)

    try {

      val database =
        client.getDatabase(DATABASE_NAME)

      val collection =
        database.getCollection(COLLECTION_NAME)

      collection.createIndex(
        Indexes.ascending("windowStart"),
        new IndexOptions().unique(true)
      )

      println("MongoDB connection successful.")
      println(s"Database: $DATABASE_NAME")
      println(s"Collection: $COLLECTION_NAME")
      println("Unique index on windowStart is ready.")

    } finally {

      client.close()
    }
  }

  // ==================================================
  // 2. CONVERT TIMESTAMP
  // ==================================================

  private def toMongoDate(timestamp: Timestamp): Date = {

    new Date(timestamp.getTime)
  }

  // ==================================================
  // 3. WRITE SPARK BATCH TO MONGODB
  // ==================================================

  def writeBatch(
                  batchDF: DataFrame,
                  batchId: Long,
                  precision: Int = 12
                ): Unit = {

    println()
    println("==========================================")
    println(s"Writing Analytics Batch $batchId to MongoDB")
    println("==========================================")

    val mongoUri = MONGO_URI
    val databaseName = DATABASE_NAME
    val collectionName = COLLECTION_NAME

    // Each non-empty Spark partition gets its own client.

    batchDF.foreachPartition { (rows: Iterator[Row]) =>

      if (rows.hasNext) {

        val client = MongoClients.create(mongoUri)

        try {

          val collection = client
            .getDatabase(databaseName)
            .getCollection(collectionName)

          rows.foreach { row =>

            // ----------------------------------------
            // Window Information
            // ----------------------------------------

            val windowStart =
              row.getAs[Timestamp]("windowStart")

            val windowEnd =
              row.getAs[Timestamp]("windowEnd")

            // ----------------------------------------
            // Editing Activity
            // ----------------------------------------

            val totalEdits =
              row.getAs[Long]("totalEdits")

            // ----------------------------------------
            // Exact vs HyperLogLog
            // ----------------------------------------

            val exactUniqueEditors =
              row.getAs[Long]("exactUniqueEditors")

            val uniqueEditorsEstimate =
              row.getAs[Long]("uniqueEditorsEstimate")

            val absoluteError =
              row.getAs[Long]("absoluteError")

            val relativeError =
              row.getAs[Double]("relativeError")

            // ----------------------------------------
            // Bot vs Human Activity
            // ----------------------------------------

            val botEdits =
              row.getAs[Long]("botEdits")

            val humanEdits =
              row.getAs[Long]("humanEdits")

            val unknownBotEdits =
              row.getAs[Long]("unknownBotEdits")

            // ----------------------------------------
            // HyperLogLog Configuration
            // ----------------------------------------

            val registerCount = 1 << precision

            val hllMemoryBytes =
              row.getAs[Long]("hllMemoryBytes")

            // ----------------------------------------
            // Build MongoDB Document
            // ----------------------------------------

            val document = new Document()

              // Window
              .append(
                "windowStart",
                toMongoDate(windowStart)
              )

              .append(
                "windowEnd",
                toMongoDate(windowEnd)
              )

              // Total activity
              .append(
                "totalEdits",
                totalEdits
              )

              // Exact vs HLL
              .append(
                "exactUniqueEditors",
                exactUniqueEditors
              )

              .append(
                "uniqueEditorsEstimate",
                uniqueEditorsEstimate
              )

              .append(
                "absoluteError",
                absoluteError
              )

              .append(
                "relativeError",
                relativeError
              )

              // Bot vs Human
              .append(
                "botEdits",
                botEdits
              )

              .append(
                "humanEdits",
                humanEdits
              )

              .append(
                "unknownBotEdits",
                unknownBotEdits
              )

              // HLL configuration
              .append(
                "precision",
                precision
              )

              .append(
                "registerCount",
                registerCount
              )

              .append(
                "hllMemoryBytes",
                hllMemoryBytes
              )

              // Batch information
              .append(
                "batchId",
                batchId
              )

              .append(
                "storedAt",
                new Date()
              )

            // ----------------------------------------
            // UPSERT DOCUMENT
            // ----------------------------------------

            collection.replaceOne(
              Filters.eq(
                "windowStart",
                toMongoDate(windowStart)
              ),
              document,
              new ReplaceOptions().upsert(true)
            )

            println(
              s"Saved window: $windowStart | " +
                s"Edits: $totalEdits | " +
                s"Exact: $exactUniqueEditors | " +
                s"HLL: $uniqueEditorsEstimate | " +
                s"Error: ${relativeError.formatted("%.3f")} % | " +
                s"Bots: $botEdits | Humans: $humanEdits"
            )
          }

        } finally {

          client.close()
        }
      }
    }

    println(s"Batch $batchId written to MongoDB.")
    println("==========================================")
  }
}