package com.aigateway.streaming

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.util.sketch.CountMinSketch

/**
 * Tenant-level, per-minute CMS frequency analytics.
 *
 * This component owns the frequency pipeline end-to-end:
 * aggregation, candidate discovery, CMS estimation, and Top-N ranking.
 *
 * CMS is used for model and endpoint frequencies only.
 * HTTP status and error metrics remain part of the exact analytics pipeline.
 */
private[streaming] object FrequencyAnalytics {

  private val GroupColumns = Seq(
    "window_start",
    "window_end",
    "tenant_id"
  )

  def buildFrequencySketches(
      events: DataFrame,
      epsilon: Double,
      confidence: Double,
      seed: Int,
      candidatePoolSize: Int,
      maxItemsTracked: Int,
      topN: Int
  ): DataFrame = {
    require(events != null, "Events DataFrame cannot be null")
    validateParameters(
      epsilon,
      confidence,
      candidatePoolSize,
      maxItemsTracked,
      topN
    )

    val normalized = SketchInputNormalizer.normalizeEvents(events)
    val watermarked = SketchInputNormalizer.applyWatermark(normalized)

    val aggregated = aggregate(
      watermarked,
      epsilon,
      confidence,
      seed,
      candidatePoolSize,
      maxItemsTracked
    )

    // Flatten Spark's window struct into the three frequency grouping keys.
    val flattened = aggregated.select(
      col("window.start").as("window_start"),
      col("window.end").as("window_end"),
      col("tenant_id"),

      col("cms_model_bytes"),
      col("candidate_models"),
      col("model_item_count"),

      col("cms_endpoint_bytes"),
      col("candidate_endpoints"),
      col("endpoint_item_count")
    )

    rank(flattened, topN)
  }

  /** Estimates a known value's frequency from a serialized CMS sketch. */
  def estimateFrequency(
      cmsBytes: Array[Byte],
      value: AnyRef
  ): Long = {
    require(cmsBytes != null, "CMS bytes cannot be null")
    require(value != null, "Value cannot be null")

    CountMinSketch
      .readFrom(cmsBytes)
      .estimateCount(value)
  }

  private def validateParameters(
      epsilon: Double,
      confidence: Double,
      candidatePoolSize: Int,
      maxItemsTracked: Int,
      topN: Int
  ): Unit = {
    require(
      epsilon > 0.0 && epsilon < 1.0,
      "CMS epsilon must be between 0 and 1"
    )
    require(
      confidence > 0.0 && confidence < 1.0,
      "CMS confidence must be between 0 and 1"
    )
    require(
      candidatePoolSize > 0 && candidatePoolSize <= 1000000,
      "candidatePoolSize must be between 1 and 1,000,000"
    )
    require(
      maxItemsTracked >= candidatePoolSize && maxItemsTracked <= 1000000,
      "maxItemsTracked must be >= candidatePoolSize and <= 1,000,000"
    )
    require(
      topN > 0 && topN <= candidatePoolSize,
      "topN must be positive and cannot exceed candidatePoolSize"
    )
  }

  /** Creates two independent frequency aggregations per window and tenant. */
  private def aggregate(
      watermarkedEvents: DataFrame,
      epsilon: Double,
      confidence: Double,
      seed: Int,
      candidatePoolSize: Int,
      maxItemsTracked: Int
  ): DataFrame = {

    watermarkedEvents
      .groupBy(
        window(
          col("_sketch_event_time"),
          ProbabilisticSketches.Defaults.WindowDuration
        ).as("window"),
        col("_sketch_tenant_id").as("tenant_id")
      )
      .agg(
        // Model request frequencies.
        count_min_sketch(
          col("_sketch_model"),
          lit(epsilon),
          lit(confidence),
          lit(seed)
        ).as("cms_model_bytes"),
        approxTopK("_sketch_model", candidatePoolSize, maxItemsTracked)
          .as("candidate_models"),
        count(col("_sketch_model")).as("model_item_count"),

        // Endpoint frequencies.
        count_min_sketch(
          col("_sketch_endpoint"),
          lit(epsilon),
          lit(confidence),
          lit(seed)
        ).as("cms_endpoint_bytes"),
        approxTopK("_sketch_endpoint", candidatePoolSize, maxItemsTracked)
          .as("candidate_endpoints"),
        count(col("_sketch_endpoint")).as("endpoint_item_count")
      )
  }

  /** Ranks model and endpoint candidates by their corresponding CMS estimates. */
  private def rank(
      flattened: DataFrame,
      topN: Int
  ): DataFrame = {
    val estimateTopModels = createRankingUdf(
      valueFieldName = "model",
      valueType = StringType,
      topN = topN
    )

    val estimateTopEndpoints = createRankingUdf(
      valueFieldName = "endpoint",
      valueType = StringType,
      topN = topN
    )

    flattened
      .withColumn(
        "top_models",
        estimateTopModels(col("cms_model_bytes"), col("candidate_models"))
      )
      .withColumn(
        "top_endpoints",
        estimateTopEndpoints(col("cms_endpoint_bytes"), col("candidate_endpoints"))
      )
      .drop(
        "candidate_models",
        "candidate_endpoints"
      )
      .select(
        (
          GroupColumns.map(col) ++ Seq(
            col("model_item_count"),
            col("cms_model_bytes"),
            col("top_models"),

            col("endpoint_item_count"),
            col("cms_endpoint_bytes"),
            col("top_endpoints")
          )
        ): _*
      )
  }

  /**
   * approx_top_k returns candidate structs whose first field is the item.
   * The CMS estimate, not approx_top_k's candidate order, determines ranking.
   */
  private def createRankingUdf(
      valueFieldName: String,
      valueType: DataType,
      topN: Int
  ): UserDefinedFunction = {
    val outputSchema = ArrayType(
      StructType(
        Seq(
          StructField("rank", IntegerType, nullable = false),
          StructField(valueFieldName, valueType, nullable = false),
          StructField("estimated_requests", LongType, nullable = false)
        )
      ),
      containsNull = false
    )

    udf(
      (
          cmsBytes: Array[Byte],
          candidates: Seq[Row]
      ) => {
        if (cmsBytes == null || candidates == null) {
          Seq.empty[Row]
        } else {
          val sketch = CountMinSketch.readFrom(cmsBytes)

          candidates.iterator
            .filter(row => row != null && row.length > 0 && !row.isNullAt(0))
            .map { candidateRow =>
              // Keep the native value type for CMS hashing.
              val value = candidateRow.get(0).asInstanceOf[AnyRef]
              (value, sketch.estimateCount(value))
            }
            .toSeq
            .sortWith { (left, right) =>
              val (leftValue, leftCount) = left
              val (rightValue, rightCount) = right
              if (leftCount != rightCount) leftCount > rightCount
              else leftValue.toString < rightValue.toString
            }
            .take(topN)
            .zipWithIndex
            .map {
              case ((value, estimatedCount), index) =>
                Row(index + 1, value, estimatedCount)
            }
        }
      },
      outputSchema
    )
  }

  private def approxTopK(
      columnName: String,
      candidatePoolSize: Int,
      maxItemsTracked: Int
  ) = {
    expr(
      s"approx_top_k($columnName, $candidatePoolSize, $maxItemsTracked)"
    )
  }
}