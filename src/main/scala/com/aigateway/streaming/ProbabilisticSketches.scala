
package com.aigateway.streaming

import org.apache.spark.sql.DataFrame

/**
 * Public facade for probabilistic analytics.
 *
 * HLL++ and CMS are implemented in separate components, while callers keep
 * using this object as the stable entry point.
 */
object ProbabilisticSketches {

  // ------------------------------------------------------------
  // Configuration
  // ------------------------------------------------------------

  object Defaults {
    val HllRelativeError: Double = 0.05

    val CmsEpsilon: Double = 0.01
    val CmsConfidence: Double = 0.99
    val CmsSeed: Int = 42

    val CandidatePoolSize: Int = 100
    val MaxItemsTracked: Int = 1000
    val TopN: Int = 10

    val WindowDuration: String = "1 minute"
    val WatermarkDelay: String = "2 minutes"
  }

  // ------------------------------------------------------------
  // 1. HLL++: Client Uniqueness
  // ------------------------------------------------------------

  /**
   * Estimates unique clients for each one-minute window,
   * tenant, and model.
   */
  def buildClientUniqueness(
      events: DataFrame,
      relativeError: Double = Defaults.HllRelativeError,
      alreadyWatermarked: Boolean = false
  ): DataFrame = {
    HllClientAnalytics.buildClientUniqueness(
      events,
      relativeError,
      alreadyWatermarked
    )
  }

  // ------------------------------------------------------------
  // 2. CMS: Frequency Analytics
  // ------------------------------------------------------------

  /**
   * CMS frequency analytics for each one-minute window and tenant:
   *
   * - Model request frequencies.
   * - Endpoint request frequencies.
   *
   * Candidate discovery uses approx_top_k.
   * CMS estimates are used to rank discovered candidates
   * and produce Top-N results.
   */
  def buildFrequencySketches(
      events: DataFrame,
      epsilon: Double = Defaults.CmsEpsilon,
      confidence: Double = Defaults.CmsConfidence,
      seed: Int = Defaults.CmsSeed,
      candidatePoolSize: Int = Defaults.CandidatePoolSize,
      maxItemsTracked: Int = Defaults.MaxItemsTracked,
      topN: Int = Defaults.TopN,
      alreadyWatermarked: Boolean = false
  ): DataFrame = {
    FrequencyAnalytics.buildFrequencySketches(
      events,
      epsilon,
      confidence,
      seed,
      candidatePoolSize,
      maxItemsTracked,
      topN,
      alreadyWatermarked
    )
  }

  // ------------------------------------------------------------
  // 3. CMS: Frequency Estimation
  // ------------------------------------------------------------

  /**
   * Estimates the frequency of a known value
   * using a serialized CMS sketch.
   */
  def estimateFrequency(
      cmsBytes: Array[Byte],
      value: AnyRef
  ): Long = {
    FrequencyAnalytics.estimateFrequency(
      cmsBytes,
      value
    )
  }
}
