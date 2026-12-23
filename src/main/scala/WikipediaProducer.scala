
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import java.util.Properties
import java.util.concurrent.atomic.AtomicInteger

import org.apache.kafka.clients.producer.{
  KafkaProducer,
  ProducerRecord,
  Callback,
  RecordMetadata
}

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper

object WikipediaProducer {

  private val KAFKA_SERVER = "127.0.0.1:9092"
  private val TOPIC = "wikipedia-raw-events"

  private val WIKIMEDIA_URL =
    "https://stream.wikimedia.org/v2/stream/recentchange"

  private val TARGET_DOMAIN = "en.wikipedia.org"

  private val failedEvents = new AtomicInteger(0)
  private val sentEvents = new AtomicInteger(0)

  @volatile private var running = true

  def main(args: Array[String]): Unit = {

    val producer = createKafkaProducer()
    val mapper = new ObjectMapper()

    Runtime.getRuntime.addShutdownHook(
      new Thread(() => {
        println("\nStopping Wikipedia Producer...")
        running = false
      })
    )

    println("======================================")
    println(" WIKIPEDIA CONTINUOUS PRODUCER")
    println("======================================")
    println("Target: " + TARGET_DOMAIN)
    println("Kafka: " + KAFKA_SERVER)
    println("Topic: " + TOPIC)
    println("Mode: Continuous")
    println("======================================")

    try {

      while (running) {

        try {

          println("\nConnecting to Wikimedia EventStreams...")

          val client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(20))
            .build()

          val request = HttpRequest.newBuilder()
            .uri(URI.create(WIKIMEDIA_URL))
            .header("Accept", "text/event-stream")
            .header("User-Agent", "WikipediaEditingMonitor/1.0")
            .GET()
            .build()

          val response = client.send(
            request,
            HttpResponse.BodyHandlers.ofLines()
          )

          if (response.statusCode() != 200) {
            response.body().close()
            throw new RuntimeException(
              s"Wikimedia HTTP error: ${response.statusCode()}"
            )
          }

          println("Connected successfully!")
          println("Receiving English Wikipedia events...\n")

          val lines = response.body().iterator()
          val eventData = new StringBuilder

          try {

            while (lines.hasNext && running) {

              val line = lines.next()

              if (line.startsWith("data:")) {

                eventData.append(line.substring(5).trim)

              } else if (line.isEmpty && eventData.nonEmpty) {

                val json = eventData.toString

                try {

                  val root: JsonNode = mapper.readTree(json)
                  val meta = root.path("meta")

                  val domain = meta.path("domain").asText("unknown")

                  // Keep English Wikipedia only
                  if (domain == TARGET_DOMAIN) {

                    val page = root.path("title").asText("unknown")
                    val user = root.path("user").asText("unknown")
                    val eventType = root.path("type").asText("unknown")
                    val timestamp = meta.path("dt").asText("")
                    val bot = root.path("bot").asBoolean(false)

                    val record = new ProducerRecord[String, String](
                      TOPIC,
                      domain,
                      json
                    )

                    producer.send(
                      record,
                      new Callback {
                        override def onCompletion(
                                                   metadata: RecordMetadata,
                                                   exception: Exception
                                                 ): Unit = {

                          if (exception != null) {

                            failedEvents.incrementAndGet()

                            System.err.println(
                              "Kafka send failed: " +
                                exception.getMessage
                            )

                          }
                        }
                      }
                    )

                    val count = sentEvents.incrementAndGet()

                    println(
                      s"[$count] $domain | $page | $user | " +
                        s"$eventType | bot=$bot | $timestamp"
                    )

                  }

                } catch {

                  case e: Exception =>
                    System.err.println(
                      "Event processing error: " + e.getMessage
                    )

                }

                eventData.clear()
              }
            }

          } finally {
            response.body().close()
          }

          producer.flush()

          if (running) {
            println("EventStream connection closed. Reconnecting...")
          }

        } catch {

          case e: InterruptedException =>
            Thread.currentThread().interrupt()
            running = false

          case e: Exception =>
            System.err.println(
              "Connection error: " + e.getMessage
            )

        }

        if (running) {

          println("Retrying connection in 5 seconds...")
          Thread.sleep(5000)

        }
      }

    } finally {

      println("\n======================================")
      println(" WIKIPEDIA PRODUCER SUMMARY")
      println("======================================")

      producer.flush()

      println("Events submitted: " + sentEvents.get())
      println("Failed Kafka sends: " + failedEvents.get())
      println("Kafka topic: " + TOPIC)

      producer.close(Duration.ofSeconds(10))

      println("Producer stopped.")
      println("======================================")
    }
  }

  private def createKafkaProducer(): KafkaProducer[String, String] = {

    val properties = new Properties()

    properties.put("bootstrap.servers", KAFKA_SERVER)

    properties.put(
      "key.serializer",
      "org.apache.kafka.common.serialization.StringSerializer"
    )

    properties.put(
      "value.serializer",
      "org.apache.kafka.common.serialization.StringSerializer"
    )

    properties.put("acks", "all")
    properties.put("enable.idempotence", "true")
    properties.put("retries", "5")
    properties.put("max.in.flight.requests.per.connection", "5")

    new KafkaProducer[String, String](properties)
  }
}
