
import java.sql.Timestamp
import scala.collection.mutable

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.Encoders

object HyperLogLogEvaluator {

  // ==============================
  // Configuration
  // ==============================

  private val KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:9092"
  private val KAFKA_TOPIC = "wikipedia-raw-events"

  private val PRECISION = 12
  private val WINDOW_DURATION_MS = 60 * 1000L

  private val OUTPUT_PATH = "outputs/hll-evaluation"

  // ==============================
  // Data Models
  // ==============================

  case class WikipediaEditEvent(
                                 eventTimestamp: Timestamp,
                                 username: String
                               )

  case class EvaluationResult(
                               windowStart: Timestamp,
                               windowEnd: Timestamp,
                               totalEdits: Long,
                               exactUniqueEditors: Long,
                               hllEstimatedEditors: Long,
                               absoluteError: Long,
                               relativeErrorPercent: Double,
                               exactTimeMs: Double,
                               hllTimeMs: Double,
                               hllMemoryBytes: Long
                             )

  // ==============================
  // Main
  // ==============================

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("HyperLogLogEvaluator")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    println("\n======================================")
    println(" HYPERLOGLOG EVALUATION")
    println(" Exact Counting vs HyperLogLog")
    println("======================================")

    println(s"Kafka: $KAFKA_BOOTSTRAP_SERVERS")
    println(s"Topic: $KAFKA_TOPIC")
    println(s"Precision: $PRECISION")
    println(s"Registers: ${1 << PRECISION}")
    println("Window Duration: 1 minute")
    println("Target Domain: en.wikipedia.org")

    // ==============================
    // 1. Read Kafka Snapshot
    // ==============================

    println("\n[1] Reading Kafka events...")

    val kafkaDF = spark.read
      .format("kafka")
      .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
      .option("subscribe", KAFKA_TOPIC)
      .option("startingOffsets", "earliest")
      .option("endingOffsets", "latest")
      .load()

    // ==============================
    // 2. Define JSON Schema
    // ==============================

    val schema = new StructType()
      .add(
        "meta",
        new StructType()
          .add("domain", StringType)
          .add("dt", StringType)
      )
      .add("type", StringType)
      .add("user", StringType)

    // ==============================
    // 3. Parse and Filter Events
    // ==============================

    val parsedDF = kafkaDF
      .select(
        from_json(
          col("value").cast("string"),
          schema
        ).as("data")
      )
      .select(
        col("data.meta.domain").as("domain"),
        col("data.meta.dt").as("eventTime"),
        col("data.type").as("eventType"),
        col("data.user").as("username")
      )
      .filter(col("domain") === "en.wikipedia.org")
      .filter(col("eventType") === "edit")
      .filter(col("username").isNotNull)
      .filter(length(trim(col("username"))) > 0)
      .withColumn(
        "eventTimestamp",
        to_timestamp(col("eventTime"))
      )
      .filter(col("eventTimestamp").isNotNull)
      .select("eventTimestamp", "username")

    val events = parsedDF
      .as[WikipediaEditEvent]
      .cache()

    val totalEvents = events.count()

    println(s"Total valid edit events: $totalEvents")

    if (totalEvents == 0) {
      println("No valid events found. Check the Kafka topic.")
      spark.stop()
      return
    }

    // ==============================
    // 4. Group Events into Windows
    // ==============================

    println("\n[2] Grouping events into 1-minute windows...")

    val groupedEvents = events.groupByKey { event =>

      val timestamp = event.eventTimestamp.getTime

      (timestamp / WINDOW_DURATION_MS) * WINDOW_DURATION_MS

    }

    // ==============================
    // 5. Exact vs HLL Evaluation
    // ==============================

    println("\n[3] Running Exact Counting and HLL...")

    val results = groupedEvents.mapGroups {
      (windowStartMs, eventIterator) =>

        // Materialize the same events for both algorithms.
        val usernames = eventIterator
          .map(_.username)
          .toArray

        val totalEdits = usernames.length.toLong

        // ------------------------------
        // Exact Counting
        // ------------------------------

        val exactStart = System.nanoTime()

        val exactUsers = mutable.HashSet.empty[String]

        usernames.foreach { username =>
          exactUsers.add(username)
        }

        val exactEnd = System.nanoTime()

        val exactUnique = exactUsers.size.toLong

        val exactTimeMs =
          (exactEnd - exactStart) / 1e6

        // ------------------------------
        // HyperLogLog
        // ------------------------------

        val hllStart = System.nanoTime()

        val hll = new HyperLogLog.Sketch(PRECISION)

        usernames.foreach { username =>
          hll.add(username)
        }

        val hllEstimate = hll.estimate().toLong

        val hllEnd = System.nanoTime()

        val hllTimeMs =
          (hllEnd - hllStart) / 1e6

        // ------------------------------
        // Error Calculation
        // ------------------------------

        val absoluteError =
          math.abs(exactUnique - hllEstimate)

        val relativeErrorPercent =
          if (exactUnique > 0) {
            absoluteError.toDouble / exactUnique * 100.0
          } else {
            0.0
          }

        // ------------------------------
        // Window Information
        // ------------------------------

        val windowStart = new Timestamp(windowStartMs)

        val windowEnd =
          new Timestamp(windowStartMs + WINDOW_DURATION_MS)

        EvaluationResult(
          windowStart = windowStart,
          windowEnd = windowEnd,
          totalEdits = totalEdits,
          exactUniqueEditors = exactUnique,
          hllEstimatedEditors = hllEstimate,
          absoluteError = absoluteError,
          relativeErrorPercent = relativeErrorPercent,
          exactTimeMs = exactTimeMs,
          hllTimeMs = hllTimeMs,
          hllMemoryBytes = hll.memoryUsageBytes
        )
    }

    // ==============================
    // 6. Display Results
    // ==============================

    println("\n[4] Evaluation Results")

    val resultDF = results.toDF()
      .orderBy("windowStart")
      .cache()

    resultDF.show(100, truncate = false)

    // ==============================
    // 7. Overall Summary
    // ==============================

    println("\n======================================")
    println(" OVERALL EVALUATION SUMMARY")
    println("======================================")

    resultDF.agg(
      count("*").as("Total Windows"),
      sum("totalEdits").as("Total Edits"),
      sum("exactUniqueEditors").as("Sum of Window Unique Editors"),
      avg("relativeErrorPercent").as("Average Relative Error (%)"),
      avg("exactTimeMs").as("Average Exact Time (ms)"),
      avg("hllTimeMs").as("Average HLL Time (ms)"),
      avg("hllMemoryBytes").as("Average HLL Memory (bytes)")
    ).show(truncate = false)

    // ==============================
    // 8. Save Results
    // ==============================

    println("\n[5] Saving evaluation results...")

    resultDF
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(OUTPUT_PATH)

    println(s"Results saved to: $OUTPUT_PATH")

    println("\n======================================")
    println(" EVALUATION COMPLETED")
    println("======================================")

    resultDF.unpersist()
    events.unpersist()

    spark.stop()
  }
}
