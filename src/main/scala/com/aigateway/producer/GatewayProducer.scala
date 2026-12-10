
package com.aigateway.producer

import com.aigateway.config.AppConfig

import org.apache.kafka.clients.producer.{
  Callback,
  KafkaProducer,
  ProducerConfig,
  ProducerRecord,
  RecordMetadata
}
import org.apache.kafka.common.serialization.StringSerializer

import java.util.Properties
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

object GatewayProducer {

  def main(args: Array[String]): Unit = {

    // Load centralized application configuration.
    val bootstrapServers = AppConfig.Kafka.bootstrapServers
    val topic = AppConfig.Kafka.topic
    val eventsPerSecond = AppConfig.Kafka.eventsPerSecond

    val producer = new KafkaProducer[String, String](
      producerProperties()
    )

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

    // Calculate the interval between events.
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

        // Generate a synthetic gateway event.
        val event = EventGenerator.nextEvent()

        // Use tenantId as the Kafka partition key.
        val record = new ProducerRecord[String, String](
          topic,
          event.tenantId,
          event.toJson
        )

        // Publish asynchronously.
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
          // Avoid generating a burst when the producer falls behind.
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

  // Build Kafka producer settings from AppConfig.
  private def producerProperties(): Properties = {

    val properties = new Properties()

    properties.put(
      ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
      AppConfig.Kafka.bootstrapServers
    )

    properties.put(
      ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
      classOf[StringSerializer].getName
    )

    properties.put(
      ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
      classOf[StringSerializer].getName
    )

    properties.put(
      ProducerConfig.ACKS_CONFIG,
      AppConfig.Kafka.acks
    )

    properties.put(
      ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
      AppConfig.Kafka.enableIdempotence.toString
    )

    properties.put(
      ProducerConfig.RETRIES_CONFIG,
      AppConfig.Kafka.retries.toString
    )

    properties.put(
      ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION,
      AppConfig.Kafka.maxInFlightRequests.toString
    )

    properties
  }
}
