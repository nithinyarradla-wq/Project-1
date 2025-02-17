package com.yelp.analytics.marts

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import com.yelp.analytics.utils.{Config, DataQuality}

/**
 * Mart: Business Metrics.
 *
 * Final analytics table for business performance:
 * - Overall business KPIs
 * - Competitive positioning
 * - Performance rankings
 */
object BusinessMetrics {

  /**
   * Run the mart transformation.
   */
  def run(spark: SparkSession): Unit = {
    println("\nProcessing: marts.business_metrics")

    // Read intermediate data
    val businessReviewsDf = spark.read.table(Config.Tables.intBusinessReviews)

    println(s"  Input records: ${businessReviewsDf.count()}")

    // Apply transformations
    val resultDf = transform(businessReviewsDf)

    // Profile the data
    DataQuality.profile(resultDf, "marts.business_metrics")

    // Write to Iceberg table
    writeToIceberg(spark, resultDf)
    println(s"  Written to ${Config.Tables.martBusinessMetrics}")
  }

  /**
   * Create business metrics mart.
   */
  def transform(df: DataFrame): DataFrame = {
    // Windows for ranking
    val stateWindow = Window.partitionBy("state").orderBy(col("avg_review_stars").desc_nulls_last)
    val cityWindow = Window.partitionBy("city", "state").orderBy(col("avg_review_stars").desc_nulls_last)
    val overallWindow = Window.orderBy(col("avg_review_stars").desc_nulls_last)

    // Calculate category-level stats
    val withCategoryStats = df
      .withColumn("primary_category",
        when(size(col("categories_array")) > 0, col("categories_array").getItem(0))
          .otherwise(lit("Uncategorized")))

    // Add rankings and percentiles
    val enrichedDf = withCategoryStats
      // Rankings
      .withColumn("state_rank", rank().over(stateWindow))
      .withColumn("city_rank", rank().over(cityWindow))
      .withColumn("overall_rank", rank().over(overallWindow))

      // Percentiles within state
      .withColumn("state_percentile",
        percent_rank().over(stateWindow) * 100)

      // Calculate composite score (weighted)
      .withColumn("composite_score",
        (coalesce(col("avg_review_stars"), lit(0.0)) * 0.4 +
         (least(col("total_reviews"), lit(100)) / 100.0) * 2.5 * 0.3 +
         (coalesce(col("engagement_score"), lit(0L)).cast("double") / 1000.0) * 0.2 +
         when(col("is_open"), 0.5).otherwise(0.0) * 0.1) * 20)

      // Performance tier
      .withColumn("performance_tier",
        when(col("state_percentile") >= 90, "Top 10%")
          .when(col("state_percentile") >= 75, "Top 25%")
          .when(col("state_percentile") >= 50, "Above Average")
          .when(col("state_percentile") >= 25, "Below Average")
          .otherwise("Bottom 25%"))

      // Review velocity category
      .withColumn("review_velocity",
        when(col("reviews_per_month") >= 10, "High")
          .when(col("reviews_per_month") >= 2, "Medium")
          .when(col("reviews_per_month") >= 0.5, "Low")
          .otherwise("Very Low"))

      // Engagement category
      .withColumn("engagement_category",
        when(col("engagement_score") >= 1000, "Highly Engaged")
          .when(col("engagement_score") >= 100, "Engaged")
          .when(col("engagement_score") >= 10, "Moderate")
          .otherwise("Low"))

      // Consistency score (inverse of rating stddev)
      .withColumn("consistency_score",
        when(col("stddev_stars").isNotNull && col("stddev_stars") > 0,
          5.0 - least(col("stddev_stars") * 2, lit(5.0)))
          .otherwise(lit(null)))

      // Add processing timestamp
      .withColumn("_mart_processed_at", current_timestamp())

      // Select final columns for the mart
      .select(
        // Identifiers
        col("business_id"),
        col("name"),
        col("city"),
        col("state"),
        col("postal_code"),
        col("latitude"),
        col("longitude"),

        // Category info
        col("primary_category"),
        col("categories"),

        // Ratings
        col("listed_stars"),
        col("avg_review_stars"),
        col("rating_difference"),
        col("rating_category"),
        col("stddev_stars"),
        col("consistency_score"),

        // Review stats
        col("total_reviews"),
        col("unique_reviewers"),
        col("reviews_per_month"),
        col("review_velocity"),

        // Engagement
        col("engagement_score"),
        col("engagement_category"),
        col("total_useful_votes"),
        col("total_funny_votes"),
        col("total_cool_votes"),

        // Status
        col("is_open"),

        // Rankings
        col("state_rank"),
        col("city_rank"),
        col("overall_rank"),
        col("state_percentile"),
        col("performance_tier"),

        // Composite score
        col("composite_score"),

        // Timeline
        col("first_review_date"),
        col("last_review_date"),
        col("review_span_days"),

        // Metadata
        col("_mart_processed_at")
      )

    enrichedDf
  }

  /**
   * Write to Iceberg table.
   */
  def writeToIceberg(spark: SparkSession, df: DataFrame): Unit = {
    spark.sql(s"""
      CREATE TABLE IF NOT EXISTS ${Config.Tables.martBusinessMetrics} (
        business_id STRING,
        name STRING,
        city STRING,
        state STRING,
        postal_code STRING,
        latitude DOUBLE,
        longitude DOUBLE,
        primary_category STRING,
        categories STRING,
        listed_stars DOUBLE,
        avg_review_stars DOUBLE,
        rating_difference DOUBLE,
        rating_category STRING,
        stddev_stars DOUBLE,
        consistency_score DOUBLE,
        total_reviews BIGINT,
        unique_reviewers BIGINT,
        reviews_per_month DOUBLE,
        review_velocity STRING,
        engagement_score BIGINT,
        engagement_category STRING,
        total_useful_votes BIGINT,
        total_funny_votes BIGINT,
        total_cool_votes BIGINT,
        is_open BOOLEAN,
        state_rank INT,
        city_rank INT,
        overall_rank INT,
        state_percentile DOUBLE,
        performance_tier STRING,
        composite_score DOUBLE,
        first_review_date DATE,
        last_review_date DATE,
        review_span_days INT,
        _mart_processed_at TIMESTAMP
      )
      USING iceberg
      PARTITIONED BY (state)
    """)

    df.writeTo(Config.Tables.martBusinessMetrics)
      .overwritePartitions()
  }
}
