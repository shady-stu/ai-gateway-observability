package com.aigateway.producer

import com.aigateway.model.GatewayEvent

import java.util.UUID
import java.util.concurrent.ThreadLocalRandom

/** Generates realistic, non-production gateway request events for the demo. */
object EventGenerator {
  private final case class Tenant(tenantId: String, clientIds: Vector[String])

  private val tenants = Vector(
    Tenant("tenant-acme", Vector("client-web", "client-mobile")),
    Tenant("tenant-globex", Vector("client-web", "client-batch")),
    Tenant("tenant-initech", Vector("client-mobile", "client-partner")),
    Tenant("tenant-umbrella", Vector("client-web", "client-partner"))
  )

  private val endpointModels = Vector(
    "/v1/chat/completions" -> Vector("gpt-4o-mini", "gpt-4o"),
    "/v1/responses" -> Vector("gpt-4.1-mini", "gpt-4.1"),
    "/v1/messages" -> Vector("claude-3-5-sonnet", "claude-3-haiku"),
    "/v1/embeddings" -> Vector("text-embedding-3-small", "text-embedding-3-large")
  )

  private val emailNames = Vector(
    "alex.morgan",
    "jamie.chen",
    "sam.patel",
    "taylor.ross",
    "casey.kim",
    "jordan.lee"
  )

  /**
   * Returns one synthetic event. Successful requests are common, with a small
   * number of rate-limit and upstream-server errors for downstream testing.
   */
  def nextEvent(): GatewayEvent = {
    val random = ThreadLocalRandom.current()
    val tenant = tenants(random.nextInt(tenants.size))
    val (endpoint, models) = endpointModels(random.nextInt(endpointModels.size))
    val model = models(random.nextInt(models.size))
    val statusCode = nextStatusCode(random.nextInt(100))
    val succeeded = statusCode == 200
    val isEmbedding = endpoint == "/v1/embeddings"

    val inputTokens =
      if (!succeeded) 0
      else if (isEmbedding) 1 + random.nextInt(4000)
      else 1 + random.nextInt(6000)

    val outputTokens =
      if (!succeeded || isEmbedding) 0
      else random.nextInt(1, 2049)

    GatewayEvent(
      requestId = UUID.randomUUID().toString,
      timestamp = System.currentTimeMillis(),
      tenantId = tenant.tenantId,
      clientId = tenant.clientIds(random.nextInt(tenant.clientIds.size)),
      endpoint = endpoint,
      model = model,
      inputTokens = inputTokens,
      outputTokens = outputTokens,
      latencyMs = nextLatencyMs(statusCode, random),
      statusCode = statusCode,
      userEmail = s"${emailNames(random.nextInt(emailNames.size))}@example.test"
    )
  }

  private def nextStatusCode(roll: Int): Int =
    if (roll < 94) 200
    else if (roll < 98) 429
    else 500

  private def nextLatencyMs(statusCode: Int, random: ThreadLocalRandom): Long =
    statusCode match {
      case 200 => random.nextLong(80L, 4001L)
      case 429 => random.nextLong(10L, 251L)
      case _   => random.nextLong(250L, 8001L)
    }
}
