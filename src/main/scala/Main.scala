
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DataType

object Main {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("WikipediaEditingMonitor")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    println("Starting Wikipedia Structured Streaming...")

    // ==========================================
    // 1. READ EVENTS FROM KAFKA
    // ==========================================

    val kafkaDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "127.0.0.1:9092")
      .option("subscribe", "wikipedia-raw-events")
      .option("startingOffsets", "latest")
      .load()

    // ==========================================
    // 2. DEFINE JSON SCHEMA
    // ==========================================

    val eventSchema = DataType.fromDDL(
      """
        STRUCT<
          meta: STRUCT<domain: STRING, dt: STRING>,
          type: STRING,
          title: STRING,
          user: STRING,
          bot: BOOLEAN,
          namespace: INT,
          timestamp: BIGINT
        >
      """
    )

    // ==========================================
    // 3. PARSE JSON EVENTS
    // ==========================================

    val parsedDF = kafkaDF
      .select(
        from_json(
          col("value").cast("string"),
          eventSchema
        ).as("event")
      )
      .select("event.*")

    // ==========================================
    // 4. FILTER ENGLISH WIKIPEDIA
    // ==========================================

    val wikipediaDF = parsedDF
      .filter(
        col("meta.domain") === "en.wikipedia.org"
      )
      .select(
        col("meta.domain").as("domain"),
        col("meta.dt").as("event_time"),
        col("type").as("event_type"),
        col("title"),
        col("user"),
        col("bot"),
        col("namespace"),
        col("timestamp")
      )
      .withColumn(
        "event_timestamp",
        to_timestamp(col("event_time"))
      )
      .filter(col("event_timestamp").isNotNull)

    // ==========================================
    // 5. QUERY 1: DISPLAY LIVE EVENTS
    // ==========================================

    println("Starting Live Events Query...")

    val liveQuery = wikipediaDF
      .drop("event_timestamp")
      .writeStream
      .queryName("WikipediaLiveEvents")
      .format("console")
      .outputMode("append")
      .option("truncate", "false")
      .option("numRows", "20")
      .option(
        "checkpointLocation",
        "checkpoints/wikipedia-live"
      )
      .start()

    // ==========================================
    // 6. QUERY 2: WINDOW AGGREGATION
    // ==========================================

    println("Starting Window Aggregation Query...")

    val windowedDF = wikipediaDF
      .filter(col("event_type") === "edit")
      .withWatermark(
        "event_timestamp",
        "2 minutes"
      )
      .groupBy(
        window(
          col("event_timestamp"),
          "1 minute"
        )
      )
      .agg(
        count("*").as("total_edits")
      )
      .select(
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("total_edits")
      )

    val aggregationQuery = windowedDF
      .writeStream
      .queryName("WikipediaWindowAggregation")
      .format("console")
      .outputMode("append")
      .option("truncate", "false")
      .option("numRows", "50")
      .option(
        "checkpointLocation",
        "checkpoints/wikipedia-aggregation"
      )
      .start()

    // ==========================================
    // 7. KEEP BOTH QUERIES RUNNING
    // ==========================================

    println("====================================")
    println("Wikipedia Streaming Started!")
    println("Domain: en.wikipedia.org")
    println("Window Duration: 1 minute")
    println("Watermark: 2 minutes")
    println("====================================")

    spark.streams.awaitAnyTermination()
  }
}
