package com.yelp.analytics.marts

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import com.yelp.analytics.utils.{Config, DataQuality}

/**
 * Mart: Category Metrics.
 *
 * Aggregated metrics by business category:
 * - Category performance comparison
 * - Market analysis
 * - Competitive landscape
 */
object CategoryMetrics {

  /**
   * Run the mart transformation.
   */
  def run(spark: SparkSession): Unit = {
    println("\nProcessing: marts.category_metrics")

    // Read intermediate data
    val businessReviewsDf = spark.read.table(Config.Tables.intBusinessReviews)

    println(s"  Input businesses: ${businessReviewsDf.count()}")

    // Apply transformations
    val resultDf = transform(businessReviewsDf)

    // Profile the data
    DataQuality.profile(resultDf, "marts.category_metrics")

    // Write to Iceberg table
    writeToIceberg(spark, resultDf)
    println(s"  Written to ${Config.Tables.martCategoryMetrics}")
  }

  /**
   * Create category metrics aggregations.
   */
  def transform(df: DataFrame): DataFrame = {
    // Explode categories to get one row per business-category
    val explodedDf = df
      .filter(size(col("categories_array")) > 0)
      .withColumn("category", explode(col("categories_array")))
      .withColumn("category", trim(col("category")))
      .filter(col("category") =!= "")

    // Aggregate by category
    val categoryStatsDf = explodedDf
      .groupBy("category")
      .agg(
        count("*").as("business_count"),
        sum("total_reviews").as("total_reviews"),
        avg("avg_review_stars").as("avg_rating"),
        stddev("avg_review_stars").as("rating_stddev"),
        min("avg_review_stars").as("min_rating"),
        max("avg_review_stars").as("max_rating"),
        avg("total_reviews").as("avg_reviews_per_business"),
        sum("engagement_score").as("total_engagement"),
        avg("engagement_score").as("avg_engagement"),
        sum(when(col("is_open"), 1).otherwise(0)).as("open_businesses"),
        sum(when(!col("is_open"), 1).otherwise(0)).as("closed_businesses"),
        countDistinct("city").as("cities_present"),
        countDistinct("state").as("states_present"),
        avg("reviews_per_month").as("avg_reviews_per_month")
      )
      // Calculate derived metrics
      .withColumn("close_rate",
        col("closed_businesses").cast("double") / col("business_count") * 100)
      .withColumn("market_share",
        col("total_reviews").cast("double") /
          sum("total_reviews").over(Window.orderBy(lit(1))) * 100)

    // Add rankings
    val rankWindow = Window.orderBy(col("business_count").desc)
    val ratingWindow = Window.orderBy(col("avg_rating").desc_nulls_last)

    val withRankings = categoryStatsDf
      .withColumn("size_rank", rank().over(rankWindow))
      .withColumn("rating_rank", rank().over(ratingWindow))
      .withColumn("size_percentile", percent_rank().over(rankWindow) * 100)

      // Category tier by size
      .withColumn("category_tier",
        when(col("size_percentile") >= 90, "Major")
          .when(col("size_percentile") >= 70, "Large")
          .when(col("size_percentile") >= 40, "Medium")
          .when(col("size_percentile") >= 10, "Small")
          .otherwise("Niche"))

      // Competition level
      .withColumn("competition_level",
        when(col("business_count") >= 1000, "Very High")
          .when(col("business_count") >= 500, "High")
          .when(col("business_count") >= 100, "Moderate")
          .when(col("business_count") >= 20, "Low")
          .otherwise("Very Low"))

      // Quality tier
      .withColumn("quality_tier",
        when(col("avg_rating") >= 4.5, "Excellent")
          .when(col("avg_rating") >= 4.0, "Very Good")
          .when(col("avg_rating") >= 3.5, "Good")
          .when(col("avg_rating") >= 3.0, "Average")
          .otherwise("Below Average"))

      // Health score (composite)
      .withColumn("category_health_score",
        (col("avg_rating") / 5.0 * 30 +
         (1 - col("close_rate") / 100) * 30 +
         least(col("avg_reviews_per_business") / 100, lit(1.0)) * 20 +
         least(col("avg_engagement") / 100, lit(1.0)) * 20))

      // Add processing timestamp
      .withColumn("_mart_processed_at", current_timestamp())

      // Select final columns
      .select(
        col("category"),

        // Size metrics
        col("business_count"),
        col("size_rank"),
        col("category_tier"),
        col("competition_level"),

        // Review metrics
        col("total_reviews"),
        col("avg_reviews_per_business"),
        col("avg_reviews_per_month"),

        // Rating metrics
        col("avg_rating"),
        col("rating_stddev"),
        col("min_rating"),
        col("max_rating"),
        col("rating_rank"),
        col("quality_tier"),

        // Engagement
        col("total_engagement"),
        col("avg_engagement"),

        // Business status
        col("open_businesses"),
        col("closed_businesses"),
        col("close_rate"),

        // Geographic spread
        col("cities_present"),
        col("states_present"),

        // Market metrics
        col("market_share"),

        // Health score
        col("category_health_score"),

        // Metadata
        col("_mart_processed_at")
      )
      .orderBy(col("business_count").desc)

    withRankings
  }

  /**
   * Write to Iceberg table.
   */
  def writeToIceberg(spark: SparkSession, df: DataFrame): Unit = {
    spark.sql(s"""
      CREATE TABLE IF NOT EXISTS ${Config.Tables.martCategoryMetrics} (
        category STRING,
        business_count BIGINT,
        size_rank INT,
        category_tier STRING,
        competition_level STRING,
        total_reviews BIGINT,
        avg_reviews_per_business DOUBLE,
        avg_reviews_per_month DOUBLE,
        avg_rating DOUBLE,
        rating_stddev DOUBLE,
        min_rating DOUBLE,
        max_rating DOUBLE,
        rating_rank INT,
        quality_tier STRING,
        total_engagement BIGINT,
        avg_engagement DOUBLE,
        open_businesses BIGINT,
        closed_businesses BIGINT,
        close_rate DOUBLE,
        cities_present BIGINT,
        states_present BIGINT,
        market_share DOUBLE,
        category_health_score DOUBLE,
        _mart_processed_at TIMESTAMP
      )
      USING iceberg
    """)

    df.writeTo(Config.Tables.martCategoryMetrics)
      .overwritePartitions()
  }
}
