
package com.aigateway.producer

import org.apache.kafka.clients.producer.{
  KafkaProducer,
  ProducerConfig,
  ProducerRecord,
  RecordMetadata
}
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.kafka.clients.producer.Callback
import java.util.Properties
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

object GatewayProducer {

  private val DefaultBootstrapServers = "localhost:29092"
  private val DefaultTopic = "ai-gateway-logs"
  private val DefaultEventsPerSecond = 50

  def main(args: Array[String]): Unit = {

    val bootstrapServers =
      sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", DefaultBootstrapServers)

    val topic =
      sys.env.getOrElse("KAFKA_TOPIC", DefaultTopic)

    val eventsPerSecond =
      sys.env.get("EVENTS_PER_SECOND")
        .map(_.toInt)
        .getOrElse(DefaultEventsPerSecond)

    require(
      eventsPerSecond >= 1 && eventsPerSecond <= 1000000,
      "EVENTS_PER_SECOND must be between 1 and 1,000,000"
    )

    val producer = new KafkaProducer[String, String](producerProperties(bootstrapServers))

    val running = new AtomicBoolean(true)
    val shutdownComplete = new CountDownLatch(1)

    val successfulEvents = new AtomicLong(0)
    val failedEvents = new AtomicLong(0)

    val mainThread = Thread.currentThread()

    // Graceful shutdown hook.
    val shutdownHook = new Thread(() => {
      println("\nShutdown requested. Stopping event generation...")

      running.set(false)
      mainThread.interrupt()

      // Wait until the main thread flushes and closes the producer.
      shutdownComplete.await()
    })

    Runtime.getRuntime.addShutdownHook(shutdownHook)

    val intervalNanos = 1_000_000_000L / eventsPerSecond

    println("======================================")
    println("AI Gateway Kafka Producer")
    println(s"Kafka brokers: $bootstrapServers")
    println(s"Topic: $topic")
    println(s"Events per second: $eventsPerSecond")
    println("Press Ctrl+C to stop.")
    println("======================================")

    var nextSendTime = System.nanoTime()

    try {
      while (running.get()) {

        val event = EventGenerator.nextEvent()

        // tenantId is the Kafka partition key.
        val record = new ProducerRecord[String, String](
          topic,
          event.tenantId,
          event.toJson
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
                  s"Failed to publish event ${event.requestId}: ${exception.getMessage}"
                )
              } else {
                successfulEvents.incrementAndGet()
              }
            }
          }
        )


        // Rate control.
        nextSendTime += intervalNanos

        val remainingNanos = nextSendTime - System.nanoTime()

        if (remainingNanos > 0) {
          TimeUnit.NANOSECONDS.sleep(remainingNanos)
        } else {
          // Avoid producing a burst if processing falls behind.
          nextSendTime = System.nanoTime()
        }
      }

    } catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()

    } finally {
      println("\nStopping producer...")

      try {
        // Wait for outstanding asynchronous sends.
        producer.flush()

        println(s"Successfully published: ${successfulEvents.get()}")
        println(s"Failed publications: ${failedEvents.get()}")

      } finally {
        producer.close()
        shutdownComplete.countDown()
        println("Kafka producer closed.")
      }
    }
  }

  private def producerProperties(bootstrapServers: String): Properties = {
    val properties = new Properties()

    properties.put(
      ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
      bootstrapServers
    )

    properties.put(
      ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
      classOf[StringSerializer].getName
    )

    properties.put(
      ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
      classOf[StringSerializer].getName
    )

    properties.put(ProducerConfig.ACKS_CONFIG, "all")
    properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    properties.put(ProducerConfig.RETRIES_CONFIG, Int.MaxValue.toString)
    properties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5")

    properties
  }
}
