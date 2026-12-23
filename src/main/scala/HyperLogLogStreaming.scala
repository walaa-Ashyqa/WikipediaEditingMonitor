
import java.sql.Timestamp

import scala.collection.mutable

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{
  GroupState,
  GroupStateTimeout,
  OutputMode,
  StreamingQuery
}

// ======================================================
// 1. INPUT EVENT
// ======================================================

case class WikipediaEditEvent(
                               eventTimestamp: Timestamp,
                               username: String,
                               botCategory: String
                             )

// ======================================================
// 2. STATE STORED FOR EACH MINUTE WINDOW
// ======================================================

case class HLLWindowState(
                           registers: Array[Byte],
                           exactEditors: Array[String],
                           totalEdits: Long,
                           botEdits: Long,
                           humanEdits: Long,
                           unknownBotEdits: Long
                         )

// ======================================================
// 3. FINAL WINDOW RESULT
// ======================================================

case class HLLWindowResult(
                            windowStart: Timestamp,
                            windowEnd: Timestamp,

                            totalEdits: Long,

                            exactUniqueEditors: Long,
                            uniqueEditorsEstimate: Long,

                            absoluteError: Long,
                            relativeError: Double,

                            botEdits: Long,
                            humanEdits: Long,
                            unknownBotEdits: Long,

                            precision: Int,
                            registerCount: Int,
                            hllMemoryBytes: Long
                          )

// ======================================================
// 4. MAIN STREAMING APPLICATION
// ======================================================

object HyperLogLogStreaming {

  private val KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:9092"
  private val KAFKA_TOPIC = "wikipedia-raw-events"

  private val TARGET_DOMAIN = "en.wikipedia.org"

  private val WINDOW_DURATION_MS = 60 * 1000L
  private val WATERMARK_DELAY = "2 minutes"

  private val HLL_PRECISION = 12

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("WikipediaHyperLogLogStreaming")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    println("==========================================")
    println(" WIKIPEDIA STREAMING ANALYTICS")
    println("==========================================")
    println(s"Target domain: $TARGET_DOMAIN")
    println(s"Kafka topic: $KAFKA_TOPIC")
    println("Window duration: 1 minute")
    println(s"Watermark: $WATERMARK_DELAY")
    println(s"HLL precision: $HLL_PRECISION")
    println("Analytics: Exact vs HLL + Bot vs Human")
    println("Storage: MongoDB")
    println("==========================================")

    // 1. Initialize MongoDB

    MongoDBWriter.initialize()

    // 2. Read from Kafka

    val kafkaStream = spark.readStream
      .format("kafka")
      .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
      )
      .option("subscribe", KAFKA_TOPIC)
      .option("startingOffsets", "latest")
      .load()

    // 3. Define Wikipedia JSON schema

    val wikipediaSchema = new StructType()
      .add(
        "meta",
        new StructType()
          .add("domain", "string")
          .add("dt", "string")
      )
      .add("type", "string")
      .add("user", "string")
      .add("bot", "boolean")

    // 4. Parse incoming JSON

    val parsedStream = kafkaStream
      .select(
        from_json(
          col("value").cast("string"),
          wikipediaSchema
        ).as("event")
      )
      .select(
        col("event.meta.domain").as("domain"),
        col("event.meta.dt").as("eventTime"),
        col("event.type").as("eventType"),
        col("event.user").as("username"),
        col("event.bot").as("bot")
      )

    // 5. Filter English Wikipedia edit events
    // Preserve unknown bot status instead of treating it as human.

    val englishEdits = parsedStream
      .filter(
        col("domain") === TARGET_DOMAIN &&
          col("eventType") === "edit" &&
          col("username").isNotNull &&
          length(trim(col("username"))) > 0
      )
      .withColumn(
        "botCategory",
        when(col("bot") === lit(true), lit("bot"))
          .when(col("bot") === lit(false), lit("human"))
          .otherwise(lit("unknown"))
      )

    // 6. Convert event time to Spark timestamp

    val timestampedEdits = englishEdits
      .select(
        to_timestamp(col("eventTime")).as("eventTimestamp"),
        col("username"),
        col("botCategory")
      )
      .filter(col("eventTimestamp").isNotNull)

    // 7. DEBUG QUERY

    val debugQuery = timestampedEdits.writeStream
      .queryName("WikipediaHLLDebugV2")
      .outputMode("append")
      .format("console")
      .option("truncate", "false")
      .option("numRows", "20")
      .option(
        "checkpointLocation",
        "checkpoints/wikipedia-hll-debug-v2"
      )
      .start()

    // 8. Apply watermark

    val watermarkedEdits = timestampedEdits
      .withWatermark("eventTimestamp", WATERMARK_DELAY)
      .as[WikipediaEditEvent]

    // 9. Group events by one-minute window

    val groupedEdits = watermarkedEdits.groupByKey { event =>

      val timestamp = event.eventTimestamp.getTime

      (timestamp / WINDOW_DURATION_MS) * WINDOW_DURATION_MS
    }

    // 10. Maintain Exact + HLL + Bot/Human state

    val analyticsResults = groupedEdits.flatMapGroupsWithState[
      HLLWindowState,
      HLLWindowResult
    ](
      OutputMode.Append(),
      GroupStateTimeout.EventTimeTimeout()
    ) {

      (
        windowStart: Long,
        events: Iterator[WikipediaEditEvent],
        state: GroupState[HLLWindowState]
      ) => {

        val windowEnd = windowStart + WINDOW_DURATION_MS

        // ------------------------------------------
        // Handle expired window
        // ------------------------------------------

        if (state.hasTimedOut) {

          if (state.exists) {

            val savedState = state.get

            val sketch =
              new HyperLogLog.Sketch(HLL_PRECISION)

            sketch.loadRegisters(savedState.registers)

            val exactCount =
              savedState.exactEditors.length.toLong

            val hllEstimate =
              sketch.estimate()

            val absoluteError =
              math.abs(hllEstimate - exactCount)

            val relativeError =
              if (exactCount == 0L) {
                0.0
              } else {
                absoluteError.toDouble /
                  exactCount.toDouble * 100.0
              }

            val result = HLLWindowResult(
              new Timestamp(windowStart),
              new Timestamp(windowEnd),

              savedState.totalEdits,

              exactCount,
              hllEstimate,

              absoluteError,
              relativeError,

              savedState.botEdits,
              savedState.humanEdits,
              savedState.unknownBotEdits,

              HLL_PRECISION,
              1 << HLL_PRECISION,
              sketch.memoryUsageBytes.toLong
            )

            state.remove()

            Iterator(result)

          } else {

            Iterator.empty
          }

        } else {

          // ------------------------------------------
          // Restore previous state or create new state
          // ------------------------------------------

          val sketch =
            new HyperLogLog.Sketch(HLL_PRECISION)

          val exactEditors = mutable.HashSet[String]()

          var totalEdits = 0L
          var botEdits = 0L
          var humanEdits = 0L
          var unknownBotEdits = 0L

          if (state.exists) {

            val savedState = state.get

            sketch.loadRegisters(savedState.registers)

            exactEditors ++= savedState.exactEditors

            totalEdits = savedState.totalEdits
            botEdits = savedState.botEdits
            humanEdits = savedState.humanEdits
            unknownBotEdits = savedState.unknownBotEdits
          }

          // ------------------------------------------
          // Process current micro-batch events
          // ------------------------------------------

          events.foreach { event =>

            // Exact distinct counting
            exactEditors.add(event.username)

            // Approximate distinct counting
            sketch.add(event.username)

            // Total edit count
            totalEdits += 1

            // Bot / Human classification
            event.botCategory match {

              case "bot" =>
                botEdits += 1

              case "human" =>
                humanEdits += 1

              case _ =>
                unknownBotEdits += 1
            }
          }

          // ------------------------------------------
          // Save updated state
          // ------------------------------------------

          state.update(
            HLLWindowState(
              sketch.getRegisters,
              exactEditors.toArray,
              totalEdits,
              botEdits,
              humanEdits,
              unknownBotEdits
            )
          )

          // Schedule event-time timeout
          state.setTimeoutTimestamp(windowEnd)

          Iterator.empty
        }
      }
    }

    // 11. Write finalized analytics results to MongoDB

    val mongoQuery: StreamingQuery =
      analyticsResults.writeStream
        .queryName("WikipediaAnalyticsMongoDB")
        .outputMode("append")
        .option(
          "checkpointLocation",
          "checkpoints/wikipedia-mongodb-v2"
        )
        .foreachBatch {
          (
            batchDS: org.apache.spark.sql.Dataset[HLLWindowResult],
            batchId: Long
          ) => {

            println()
            println("==========================================")
            println(s"Processing Analytics Batch: $batchId")
            println("Writing Exact + HLL + Bot/Human results...")
            println("==========================================")

            MongoDBWriter.writeBatch(
              batchDS.toDF(),
              batchId,
              precision = HLL_PRECISION
            )
          }
        }
        .start()

    println()
    println("Wikipedia analytics streaming started.")
    println("MongoDB query started.")
    println("Waiting for English Wikipedia edit events...")
    println()

    // 12. Monitor streaming progress

    val monitorThread = new Thread(() => {

      while (mongoQuery.isActive) {

        try {

          val progress = mongoQuery.lastProgress

          if (progress != null) {

            println()
            println("========== STREAMING DEBUG ==========")

            println(s"Batch ID: ${progress.batchId}")
            println(s"Input Rows: ${progress.numInputRows}")

            val watermark =
              if (
                progress.eventTime != null &&
                  progress.eventTime.containsKey("watermark")
              ) {
                progress.eventTime.get("watermark")
              } else {
                "Not available"
              }

            println(s"Watermark: $watermark")

            println("State Operators:")

            if (progress.stateOperators.nonEmpty) {

              progress.stateOperators.foreach { operator =>

                println(
                  s"  Total Rows: ${operator.numRowsTotal}"
                )

                println(
                  s"  Updated Rows: ${operator.numRowsUpdated}"
                )

                println(
                  s"  Removed Rows: ${operator.numRowsRemoved}"
                )

                println(
                  s"  Memory Used: ${operator.memoryUsedBytes} bytes"
                )
              }

            } else {

              println("  No state operator information available.")
            }

            println("=====================================")
          }

        } catch {

          case e: Exception =>
            println(s"Monitoring error: ${e.getMessage}")
        }

        Thread.sleep(10000)
      }
    })

    monitorThread.setName("Wikipedia-Analytics-Monitor")
    monitorThread.setDaemon(true)
    monitorThread.start()

    // 13. Keep application running

    try {

      mongoQuery.awaitTermination()

    } finally {

      if (debugQuery.isActive) {
        debugQuery.stop()
      }

      spark.stop()
    }
  }
}