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

import java.util.Comparator
import java.util.Properties
import java.util.concurrent.{CountDownLatch, ThreadLocalRandom, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

object GatewayProducer {

  private final case class DelayedSend(
      sendAtNanos: Long,
      key: String,
      payload: String,
      requestIdForLog: String
  )

  /**
   * Pure pacing schedule: baseline EPS, overridden during spike windows
   * (first spikeDurationSeconds of every spikeIntervalSeconds cycle) and
   * dip windows (first dipDurationSeconds of every dipIntervalSeconds
   * cycle). Dips take precedence when windows overlap. Interval 0
   * disables that feature. Returns 0 only when a dip with dip-eps 0 is
   * active (pause generation, still drain delayed sends).
   */
  def targetEps(
      elapsedSeconds: Double,
      baselineEps: Double,
      spikeIntervalSeconds: Long,
      spikeDurationSeconds: Long,
      spikeEps: Int,
      dipIntervalSeconds: Long,
      dipDurationSeconds: Long,
      dipEps: Int
  ): Double = {
    var eps = baselineEps
    if (spikeIntervalSeconds > 0 && spikeDurationSeconds > 0 &&
        elapsedSeconds % spikeIntervalSeconds < spikeDurationSeconds) {
      eps = spikeEps.toDouble
    }
    if (dipIntervalSeconds > 0 && dipDurationSeconds > 0 &&
        elapsedSeconds % dipIntervalSeconds < dipDurationSeconds) {
      eps = dipEps.toDouble
    }
    eps
  }

  def main(args: Array[String]): Unit = {

    // Load centralized application configuration.
    val bootstrapServers = AppConfig.Kafka.bootstrapServers
    val topic = AppConfig.Kafka.topic
    val eventsPerSecond = AppConfig.Kafka.eventsPerSecond
    val gen = AppConfig.Generator

    val eventConfig = EventGenerator.GeneratorConfig(
      status200Percent = gen.status200Percent,
      status400Percent = gen.status400Percent,
      status401Percent = gen.status401Percent,
      status429Percent = gen.status429Percent,
      status500Percent = gen.status500Percent,
      status503Percent = gen.status503Percent,
      status504Percent = gen.status504Percent,
      paretoEnabled = gen.paretoEnabled,
      paretoAlpha = gen.paretoAlpha,
      clientsPerTenant = gen.clientsPerTenant,
      multiEndpoint = gen.multiEndpoint
    )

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

    // Bounded out-of-order delay queue: at most delayQueueMaxSize payloads
    // are held; when full, events are sent immediately instead of delayed.
    val delayQueue = new java.util.PriorityQueue[DelayedSend](
      1024,
      new Comparator[DelayedSend] {
        override def compare(a: DelayedSend, b: DelayedSend): Int =
          java.lang.Long.compare(a.sendAtNanos, b.sendAtNanos)
      }
    )

    println("======================================")
    println("AI Gateway Kafka Producer")
    println(s"Kafka brokers: $bootstrapServers")
    println(s"Topic: $topic")
    println(s"Events per second (baseline): $eventsPerSecond")
    println(s"Clients per tenant: ${gen.clientsPerTenant} | Multi-endpoint: ${gen.multiEndpoint} | Pareto: ${gen.paretoEnabled} (alpha=${gen.paretoAlpha})")
    println(
      s"Spikes: every ${gen.spikeIntervalSeconds}s for ${gen.spikeDurationSeconds}s " +
        s"at ${gen.spikeEps} eps | Dips: every ${gen.dipIntervalSeconds}s for " +
        s"${gen.dipDurationSeconds}s at ${gen.dipEps} eps")
    println(
      s"Duplicates: ${gen.duplicatePercent}% | Out-of-order: ${gen.outOfOrderPercent}% " +
        s"delay ${gen.outOfOrderDelayMinMs}-${gen.outOfOrderDelayMaxMs}ms " +
        s"(queue max ${gen.delayQueueMaxSize}) | Malformed: ${gen.malformedPercent}%")
    println("Press Ctrl+C to stop.")
    println("======================================")

    def sendRecord(key: String, payload: String, requestIdForLog: String): Unit = {
      producer.send(
        new ProducerRecord[String, String](topic, key, payload),
        new Callback {
          override def onCompletion(
              metadata: RecordMetadata,
              exception: Exception
          ): Unit = {
            if (exception != null) {
              failedEvents.incrementAndGet()
              System.err.println(
                s"Failed to publish event $requestIdForLog: ${exception.getMessage}"
              )
            } else {
              successfulEvents.incrementAndGet()
            }
          }
        }
      )
      ()
    }

    def drainDueDelays(): Unit = {
      val now = System.nanoTime()
      while (!delayQueue.isEmpty && delayQueue.peek().sendAtNanos <= now) {
        val delayed = delayQueue.poll()
        sendRecord(delayed.key, delayed.payload, delayed.requestIdForLog)
      }
    }

    val startNanos = System.nanoTime()
    var nextSendTime = startNanos

    try {
      while (running.get()) {
        drainDueDelays()

        val elapsedSeconds =
          (System.nanoTime() - startNanos).toDouble / 1e9
        val currentEps = targetEps(
          elapsedSeconds,
          eventsPerSecond.toDouble,
          gen.spikeIntervalSeconds,
          gen.spikeDurationSeconds,
          gen.spikeEps,
          gen.dipIntervalSeconds,
          gen.dipDurationSeconds,
          gen.dipEps
        )

        if (currentEps <= 0.0) {
          // Dip pause: generate nothing, but keep draining delayed sends.
          TimeUnit.MILLISECONDS.sleep(100)
        } else {
          val random = ThreadLocalRandom.current()

          if (random.nextDouble() * 100.0 < gen.malformedPercent) {
            // Malformed test traffic replaces a normal slot; it is never
            // delayed or duplicated.
            val (key, payload) = EventGenerator.malformedPayload()
            sendRecord(key, payload, "malformed")
          } else {
            val event = EventGenerator.nextEvent(eventConfig)
            // Serialise exactly once: duplicates resend this same payload
            // (identical requestId, timestamp and every other field), and
            // delayed sends retain the original payload unchanged.
            val payload = event.toJson

            if (random.nextDouble() * 100.0 < gen.outOfOrderPercent &&
                delayQueue.size() < gen.delayQueueMaxSize) {
              val delayRange =
                gen.outOfOrderDelayMaxMs - gen.outOfOrderDelayMinMs + 1L
              val delayMs = gen.outOfOrderDelayMinMs +
                random.nextLong(delayRange)
              delayQueue.offer(DelayedSend(
                System.nanoTime() + delayMs * 1000000L,
                event.tenantId,
                payload,
                event.requestId
              ))
              ()
            } else {
              sendRecord(event.tenantId, payload, event.requestId)
              if (random.nextDouble() * 100.0 < gen.duplicatePercent) {
                sendRecord(event.tenantId, payload, event.requestId)
              }
            }
          }

          // Rate control (dynamic: interval follows the current schedule).
          val intervalNanos = (1000000000.0 / currentEps).toLong
          nextSendTime += intervalNanos
          val remainingNanos = nextSendTime - System.nanoTime()
          if (remainingNanos > 0) {
            TimeUnit.NANOSECONDS.sleep(remainingNanos)
          } else {
            // Avoid generating a burst when the producer falls behind;
            // the achieved rate then trails the schedule (never silently
            // claimed as met -- generation itself is the limiter).
            nextSendTime = System.nanoTime()
          }
        }
      }
    } catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()

    } finally {
      println("\nStopping producer...")

      try {
        // Flush any still-delayed payloads immediately (bounded queue).
        while (!delayQueue.isEmpty) {
          val delayed = delayQueue.poll()
          sendRecord(delayed.key, delayed.payload, delayed.requestIdForLog)
        }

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
