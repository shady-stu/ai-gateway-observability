
package com.aigateway.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.util.sketch.CountMinSketch

/**
 * Probabilistic analytics utilities for AI Gateway Observability.
 *
 * Supported algorithms:
 * 1. HyperLogLog++ (HLL++) - approximate distinct counting.
 * 2. Count-Min Sketch (CMS) - approximate frequency estimation.
 *
 * Candidate discovery is handled separately using Spark's freqItems.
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

    val CandidateSupport: Double = 0.01
  }

  // ------------------------------------------------------------
  // Result model
  // ------------------------------------------------------------

  final case class FrequencyEstimate(
      value: String,
      estimatedCount: Long
  )

  // ------------------------------------------------------------
  // 1. HyperLogLog++
  // ------------------------------------------------------------

  /**
   * Estimates the number of distinct non-null values in a column.
   *
   * Example:
   * estimateDistinctCount(df, "client_id")
   */
  def estimateDistinctCount(
      df: DataFrame,
      columnName: String,
      relativeError: Double = Defaults.HllRelativeError
  ): Long = {

    requireColumn(df, columnName)

    require(
      relativeError > 0.0 && relativeError < 1.0,
      "HLL relativeError must be between 0 and 1"
    )

    val result = df
      .agg(
        approx_count_distinct(
          col(columnName),
          relativeError
        ).as("estimated_distinct")
      )
      .first()

    result.getLong(0)
  }

  // ------------------------------------------------------------
  // 2. Count-Min Sketch
  // ------------------------------------------------------------

  /**
   * Builds a distributed Count-Min Sketch for a string column.
   *
   * Spark performs the aggregation across partitions.
   *
   * Example:
   * val sketch = buildCountMinSketch(df, "model")
   */
  def buildCountMinSketch(
      df: DataFrame,
      columnName: String,
      epsilon: Double = Defaults.CmsEpsilon,
      confidence: Double = Defaults.CmsConfidence,
      seed: Int = Defaults.CmsSeed
  ): CountMinSketch = {

    requireColumn(df, columnName)

    require(
      epsilon > 0.0 && epsilon < 1.0,
      "CMS epsilon must be between 0 and 1"
    )

    require(
      confidence > 0.0 && confidence < 1.0,
      "CMS confidence must be between 0 and 1"
    )

    val normalizedDf = df
      .select(
        col(columnName)
          .cast("string")
          .as(columnName)
      )
      .filter(col(columnName).isNotNull)

    normalizedDf.stat.countMinSketch(
      col(columnName),
      epsilon,
      confidence,
      seed
    )
  }

  /**
   * Estimates the frequency of one known candidate.
   *
   * CMS estimates are upper bounds on the true frequency.
   */
  def estimateFrequency(
      sketch: CountMinSketch,
      value: String
  ): Long = {

    require(sketch != null, "CMS sketch cannot be null")
    require(value != null, "Candidate value cannot be null")

    sketch.estimateCount(value)
  }

  /**
   * Estimates frequencies for a collection of candidates.
   *
   * CMS does not discover candidate names by itself.
   * Candidates must be supplied separately.
   */
 
def estimateCandidates(
    sketch: CountMinSketch,
    candidates: Iterable[String]
): Seq[FrequencyEstimate] = {

  require(sketch != null, "CMS sketch cannot be null")

  candidates
    .filter((candidate: String) => candidate != null)
    .toSet
    .toSeq
    .map((candidate: String) =>
      FrequencyEstimate(
        value = candidate,
        estimatedCount = sketch.estimateCount(candidate)
      )
    )
    .sortBy((result: FrequencyEstimate) => -result.estimatedCount)
}


  // ------------------------------------------------------------
  // 3. Candidate discovery
  // ------------------------------------------------------------

  /**
   * Finds approximate frequent candidates using Spark's freqItems.
   *
   * These candidates can then be queried against the CMS.
   *
   * Note:
   * freqItems is a candidate-discovery mechanism, not the CMS itself.
   */
 
def discoverCandidates(
      df: DataFrame,
      columnName: String,
      support: Double = Defaults.CandidateSupport
  ): Seq[String] = {

    requireColumn(df, columnName)

    require(
      support > 0.0 && support <= 1.0,
      "Candidate support must be between 0 and 1"
    )

    val normalizedDf = df
      .select(
        col(columnName)
          .cast("string")
          .as(columnName)
      )
      .filter(col(columnName).isNotNull)

    val resultColumn = s"${columnName}_freqItems"

    val result = normalizedDf
      .stat
      .freqItems(Array(columnName), support)
      .first()

 
    val rawCandidates =
      Option(result.getAs[scala.collection.Seq[String]](resultColumn))
        .getOrElse(scala.collection.Seq.empty)

    rawCandidates
      .filter((candidate: String) => candidate != null)
      .distinct
      .toSeq
  }

  // ------------------------------------------------------------
  // 4. Sketch information
  // ------------------------------------------------------------

  def describe(sketch: CountMinSketch): Map[String, Any] = {

    require(sketch != null, "CMS sketch cannot be null")

    Map(
      "totalCount" -> sketch.totalCount(),
      "relativeError" -> sketch.relativeError(),
      "confidence" -> sketch.confidence(),
      "depth" -> sketch.depth(),
      "width" -> sketch.width()
    )
  }

  // ------------------------------------------------------------
  // Internal validation
  // ------------------------------------------------------------

  private def requireColumn(
      df: DataFrame,
      columnName: String
  ): Unit = {

    require(df != null, "DataFrame cannot be null")

    require(
      columnName != null && columnName.trim.nonEmpty,
      "Column name cannot be empty"
    )

    require(
      df.columns.contains(columnName),
      s"Column '$columnName' does not exist in DataFrame"
    )
  }
}