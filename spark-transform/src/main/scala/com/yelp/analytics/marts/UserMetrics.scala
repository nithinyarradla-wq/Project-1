package com.yelp.analytics.marts

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import com.yelp.analytics.utils.{Config, DataQuality}

/**
 * Mart: User Metrics.
 *
 * Final analytics table for user behavior:
 * - User engagement and influence
 * - Reviewer segmentation
 * - Activity patterns
 */
object UserMetrics {

  /**
   * Run the mart transformation.
   */
  def run(spark: SparkSession): Unit = {
    println("\nProcessing: marts.user_metrics")

    // Read intermediate data
    val userActivityDf = spark.read.table(Config.Tables.intUserActivity)

    println(s"  Input records: ${userActivityDf.count()}")

    // Apply transformations
    val resultDf = transform(userActivityDf)

    // Profile the data
    DataQuality.profile(resultDf, "marts.user_metrics")

    // Write to Iceberg table
    writeToIceberg(spark, resultDf)
    println(s"  Written to ${Config.Tables.martUserMetrics}")
  }

  /**
   * Create user metrics mart.
   */
  def transform(df: DataFrame): DataFrame = {
    // Windows for ranking
    val influenceWindow = Window.orderBy(col("influence_score").desc_nulls_last)
    val reviewCountWindow = Window.orderBy(col("actual_review_count").desc_nulls_last)

    val enrichedDf = df
      // Rankings
      .withColumn("influence_rank", rank().over(influenceWindow))
      .withColumn("review_count_rank", rank().over(reviewCountWindow))
      .withColumn("influence_percentile", percent_rank().over(influenceWindow) * 100)

      // Influence tier
      .withColumn("influence_tier",
        when(col("influence_percentile") >= 99, "Top 1%")
          .when(col("influence_percentile") >= 95, "Top 5%")
          .when(col("influence_percentile") >= 90, "Top 10%")
          .when(col("influence_percentile") >= 75, "Top 25%")
          .otherwise("Regular"))

      // Reviewer persona based on behavior
      .withColumn("reviewer_persona",
        when(col("is_elite") && col("influence_score") >= 500, "Elite Influencer")
          .when(col("positivity_ratio") >= 0.8 && col("actual_review_count") >= 20, "Enthusiast")
          .when(col("positivity_ratio") <= 0.3 && col("actual_review_count") >= 20, "Critical Reviewer")
          .when(col("cities_reviewed") >= 10, "Explorer")
          .when(col("actual_review_count") >= 50, "Prolific Reviewer")
          .when(col("avg_word_count") >= 100, "Detailed Reviewer")
          .when(col("actual_review_count") >= 1, "Casual Contributor")
          .otherwise("Inactive"))

      // Activity status
      .withColumn("activity_status",
        when(datediff(current_date(), col("last_review_date")) <= 30, "Active")
          .when(datediff(current_date(), col("last_review_date")) <= 90, "Recent")
          .when(datediff(current_date(), col("last_review_date")) <= 365, "Dormant")
          .otherwise("Churned"))

      // Helpfulness score (votes per review)
      .withColumn("helpfulness_score",
        when(col("actual_review_count") > 0,
          col("total_votes_received").cast("double") / col("actual_review_count"))
          .otherwise(lit(0.0)))

      // Quality tier based on helpfulness
      .withColumn("quality_tier",
        when(col("helpfulness_score") >= 5, "Highly Valued")
          .when(col("helpfulness_score") >= 2, "Valued")
          .when(col("helpfulness_score") >= 1, "Appreciated")
          .when(col("helpfulness_score") >= 0.5, "Contributing")
          .otherwise("Starting Out"))

      // Loyalty score (tenure weighted by activity)
      .withColumn("loyalty_score",
        when(col("tenure_days") > 0 && col("actual_review_count") > 0,
          log1p(col("actual_review_count")) * log1p(col("tenure_days") / 365.0) * 10)
          .otherwise(lit(0.0)))

      // Add processing timestamp
      .withColumn("_mart_processed_at", current_timestamp())

      // Select final columns
      .select(
        // Identifiers
        col("user_id"),
        col("name"),

        // Activity stats
        col("yelping_since"),
        col("tenure_days"),
        col("actual_review_count"),
        col("reviews_per_month"),
        col("reviewer_type"),
        col("activity_status"),

        // Rating behavior
        col("avg_rating_given"),
        col("rating_stddev"),
        col("positivity_ratio"),
        col("five_star_count"),
        col("one_star_count"),

        // Influence metrics
        col("influence_score"),
        col("influence_rank"),
        col("influence_percentile"),
        col("influence_tier"),

        // Engagement
        col("total_votes_received"),
        col("useful_votes_received"),
        col("funny_votes_received"),
        col("cool_votes_received"),
        col("engagement_level"),

        // Quality
        col("helpfulness_score"),
        col("quality_tier"),

        // Social
        col("fans"),
        col("friend_count"),
        col("total_compliments"),

        // Elite status
        col("is_elite"),
        col("elite_years_count"),

        // Geographic reach
        col("unique_businesses_reviewed"),
        col("cities_reviewed"),
        col("states_reviewed"),

        // Category preference
        col("top_category"),
        col("top_category_count"),

        // Review quality
        col("avg_review_length"),
        col("avg_word_count"),

        // Persona and scores
        col("reviewer_persona"),
        col("loyalty_score"),

        // Timeline
        col("first_review_date"),
        col("last_review_date"),
        col("activity_span_days"),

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
      CREATE TABLE IF NOT EXISTS ${Config.Tables.martUserMetrics} (
        user_id STRING,
        name STRING,
        yelping_since DATE,
        tenure_days INT,
        actual_review_count BIGINT,
        reviews_per_month DOUBLE,
        reviewer_type STRING,
        activity_status STRING,
        avg_rating_given DOUBLE,
        rating_stddev DOUBLE,
        positivity_ratio DOUBLE,
        five_star_count BIGINT,
        one_star_count BIGINT,
        influence_score DOUBLE,
        influence_rank INT,
        influence_percentile DOUBLE,
        influence_tier STRING,
        total_votes_received BIGINT,
        useful_votes_received BIGINT,
        funny_votes_received BIGINT,
        cool_votes_received BIGINT,
        engagement_level STRING,
        helpfulness_score DOUBLE,
        quality_tier STRING,
        fans BIGINT,
        friend_count INT,
        total_compliments BIGINT,
        is_elite BOOLEAN,
        elite_years_count INT,
        unique_businesses_reviewed BIGINT,
        cities_reviewed BIGINT,
        states_reviewed BIGINT,
        top_category STRING,
        top_category_count BIGINT,
        avg_review_length DOUBLE,
        avg_word_count DOUBLE,
        reviewer_persona STRING,
        loyalty_score DOUBLE,
        first_review_date DATE,
        last_review_date DATE,
        activity_span_days INT,
        _mart_processed_at TIMESTAMP
      )
      USING iceberg
    """)

    df.writeTo(Config.Tables.martUserMetrics)
      .overwritePartitions()
  }
}
