package com.aigateway.producer

import com.aigateway.model.GatewayEvent

import java.util.UUID
import java.util.concurrent.ThreadLocalRandom

/** Generates realistic, non-production gateway request events for the demo. */
object EventGenerator {

  /**
   * Generator distribution knobs. Defaults reproduce the pre-ENG-402
   * behaviour: 94% 200 / 4% 429 / 2% 500, uniform tenants/clients.
   * Status percentages are weights and are normalised by their sum here;
   * AppConfig additionally validates that they sum to 100.
   */
  final case class GeneratorConfig(
      status200Percent: Double = 94.0,
      status400Percent: Double = 0.0,
      status401Percent: Double = 0.0,
      status429Percent: Double = 4.0,
      status500Percent: Double = 2.0,
      status503Percent: Double = 0.0,
      status504Percent: Double = 0.0,
      paretoEnabled: Boolean = false,
      paretoAlpha: Double = 1.0,
      // Clients generated per tenant. The default (2) preserves the original
      // demo populations; larger values stress cardinality sketches (HLL++).
      clientsPerTenant: Int = 2,
      // When true, GPT models are also served via /v1/responses (in addition
      // to /v1/chat/completions), so endpoint frequency ranking is non-trivial.
      multiEndpoint: Boolean = false
  )

  object GeneratorConfig {
    val defaults: GeneratorConfig = GeneratorConfig()
  }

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

  // Endpoints that can serve each model when multiEndpoint is enabled.
  // GPT chat models accept both chat completions and responses APIs;
  // Claude and embedding models keep their single endpoint.
  private val modelEndpoints: Map[String, Vector[String]] = Map(
    "gpt-4o-mini" -> Vector("/v1/chat/completions", "/v1/responses"),
    "gpt-4o" -> Vector("/v1/chat/completions", "/v1/responses"),
    "gpt-4.1-mini" -> Vector("/v1/chat/completions", "/v1/responses"),
    "gpt-4.1" -> Vector("/v1/chat/completions", "/v1/responses"),
    "claude-3-5-sonnet" -> Vector("/v1/messages"),
    "claude-3-haiku" -> Vector("/v1/messages"),
    "text-embedding-3-small" -> Vector("/v1/embeddings"),
    "text-embedding-3-large" -> Vector("/v1/embeddings")
  )

  private val allModels: Vector[String] =
    endpointModels.flatMap(_._2).distinct

  // Tenant populations are built once per clientsPerTenant value and cached.
  // With the default (2) the original named client pairs are preserved.
  private val tenantsCache =
    new scala.collection.concurrent.TrieMap[Int, Vector[Tenant]]()

  private def tenantsFor(clientsPerTenant: Int): Vector[Tenant] =
    tenantsCache.getOrElseUpdate(clientsPerTenant, {
      if (clientsPerTenant <= 2) tenants
      else
        tenants.zipWithIndex.map { case (base, tenantIndex) =>
          Tenant(
            base.tenantId,
            Vector.tabulate(clientsPerTenant)(i => s"client-$tenantIndex-$i"))
        }
    })

  private val emailNames = Vector(
    "alex.morgan",
    "jamie.chen",
    "sam.patel",
    "taylor.ross",
    "casey.kim",
    "jordan.lee"
  )

  // Stable client -> email mapping (same client always maps to same email).
  private val emailByClient = Map(
    "client-web" -> "alex.morgan@example.test",
    "client-mobile" -> "jamie.chen@example.test",
    "client-batch" -> "sam.patel@example.test",
    "client-partner" -> "taylor.ross@example.test"
  )

  private val StatusOrder = Seq(200, 400, 401, 429, 500, 503, 504)

  /**
   * Returns one synthetic event. Status-specific token/latency rules:
   * 200: realistic tokens, chat latency correlated with output tokens;
   * 400: output 0, input generated as for a successful request;
   * 401: input/output 0, fast rejection;
   * 429: output 0, fast rejection;
   * 500/503: output 0, variable latency; 504: output 0, timeout latency.
   * Embeddings always have outputTokens = 0.
   */
  def nextEvent(config: GeneratorConfig = GeneratorConfig.defaults): GatewayEvent = {
    val random = ThreadLocalRandom.current()
    val allTenants = tenantsFor(config.clientsPerTenant)
    val tenant = allTenants(weightedIndex(random, tenantWeights(config, allTenants.size)))
    val clientId = tenant.clientIds(
      weightedIndex(random, clientWeights(tenant.clientIds.size, config)))
    val (endpoint, model) =
      if (config.multiEndpoint) {
        val m = allModels(random.nextInt(allModels.size))
        val endpoints = modelEndpoints(m)
        (endpoints(random.nextInt(endpoints.size)), m)
      } else {
        val (ep, models) = endpointModels(random.nextInt(endpointModels.size))
        (ep, models(random.nextInt(models.size)))
      }
    val statusCode = nextStatusCode(random, config)
    val isEmbedding = endpoint == "/v1/embeddings"

    val (inputTokens, outputTokens, latencyMs) = statusCode match {
      case 200 if isEmbedding =>
        (1 + random.nextInt(4000), 0, random.nextLong(80L, 4001L))
      case 200 =>
        val out = random.nextInt(1, 2049)
        val in = 1 + random.nextInt(6000)
        // Latency grows with output tokens (plus jitter), roughly the
        // previous 80-4000ms range.
        val latency = 80L + out.toLong + random.nextInt(out).toLong
        (in, out, latency)
      case 400 =>
        (inputTokensFor(isEmbedding, random), 0, random.nextLong(10L, 501L))
      case 401 =>
        (0, 0, random.nextLong(5L, 101L))
      case 429 =>
        (0, 0, random.nextLong(10L, 251L))
      case 504 =>
        (0, 0, random.nextLong(10000L, 30001L))
      case _ => // 500, 503
        (0, 0, random.nextLong(250L, 8001L))
    }

    GatewayEvent(
      requestId = UUID.randomUUID().toString,
      timestamp = System.currentTimeMillis(),
      tenantId = tenant.tenantId,
      clientId = clientId,
      endpoint = endpoint,
      model = model,
      inputTokens = inputTokens,
      outputTokens = outputTokens,
      latencyMs = latencyMs,
      statusCode = statusCode,
      userEmail = emailForClient(clientId)
    )
  }

  /**
   * One deliberately malformed payload (key, payload) for downstream
   * rejection testing. Kinds: invalid JSON, truncated JSON, negative
   * tokens, out-of-range status (999), blank tenant, missing model field.
   * Every kind is dropped before both streams: invalid/truncated JSON
   * fails parsing to null fields, the rest fail SanitizerAndCost
   * validation. No malformed kind reaches Stream A or Stream B.
   */
  def malformedPayload(): (String, String) = {
    val random = ThreadLocalRandom.current()
    random.nextInt(6) match {
      case 0 =>
        ("malformed-events", "this-is-not-json{")
      case 1 =>
        val e = nextEvent()
        (e.tenantId, e.toJson.dropRight(12))
      case 2 =>
        val e = nextEvent()
        (e.tenantId, e.copy(inputTokens = -5).toJson)
      case 3 =>
        val e = nextEvent()
        (e.tenantId, e.copy(statusCode = 999).toJson)
      case 4 =>
        val e = nextEvent()
        (e.tenantId, e.copy(tenantId = " ").toJson)
      case _ =>
        val e = nextEvent()
        (e.tenantId,
          s"""{"requestId":"${e.requestId}","timestamp":${e.timestamp},""" +
            s""""tenantId":"${e.tenantId}","clientId":"${e.clientId}", """ +
            s""""endpoint":"${e.endpoint}","inputTokens":${e.inputTokens}, """ +
            s""""outputTokens":${e.outputTokens},"latencyMs":${e.latencyMs}, """ +
            s""""statusCode":${e.statusCode},"user_email":"${e.userEmail}"}""")
    }
  }

  private def emailForClient(clientId: String): String =
    emailByClient.getOrElse(clientId, {
      val name = emailNames(
        (clientId.hashCode & Int.MaxValue) % emailNames.size)
      s"$name@example.test"
    })

  private def inputTokensFor(isEmbedding: Boolean, random: ThreadLocalRandom): Int =
    if (isEmbedding) 1 + random.nextInt(4000) else 1 + random.nextInt(6000)

  private def nextStatusCode(
      random: ThreadLocalRandom,
      config: GeneratorConfig
  ): Int = {
    val weights = Seq(
      config.status200Percent,
      config.status400Percent,
      config.status401Percent,
      config.status429Percent,
      config.status500Percent,
      config.status503Percent,
      config.status504Percent
    )
    StatusOrder(weightedIndex(random, weights))
  }

  private def tenantWeights(config: GeneratorConfig, tenantCount: Int): Seq[Double] =
    rankWeights(tenantCount, config)

  private def clientWeights(count: Int, config: GeneratorConfig): Seq[Double] =
    rankWeights(count, config)

  // Pareto-style weights 1/(rank+1)^alpha when enabled, uniform otherwise.
  private def rankWeights(count: Int, config: GeneratorConfig): Seq[Double] =
    if (config.paretoEnabled)
      (1 to count).map(i => 1.0 / java.lang.Math.pow(i.toDouble, config.paretoAlpha))
    else
      Seq.fill(count)(1.0)

  private def weightedIndex(random: ThreadLocalRandom, weights: Seq[Double]): Int = {
    val total = weights.sum
    if (total <= 0.0 || weights.isEmpty) 0
    else {
      var remaining = random.nextDouble() * total
      var index = 0
      while (index < weights.length - 1 && remaining >= weights(index)) {
        remaining -= weights(index)
        index += 1
      }
      index
    }
  }
}
