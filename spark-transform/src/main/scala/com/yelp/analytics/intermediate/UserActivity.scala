package com.yelp.analytics.intermediate

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import com.yelp.analytics.utils.{Config, DataQuality}

/**
 * Intermediate transformation: User Activity.
 *
 * Enriches user data with their review activity:
 * - Review patterns and trends
 * - Business category preferences
 * - Rating behavior analysis
 * - Activity timeline
 */
object UserActivity {

  /**
   * Run the intermediate transformation.
   */
  def run(spark: SparkSession): Unit = {
    println("\nProcessing: intermediate.user_activity")

    // Read staging data
    val usersDf = spark.read.table(Config.Tables.stgUsers)
    val reviewsDf = spark.read.table(Config.Tables.stgReviews)
    val businessesDf = spark.read.table(Config.Tables.stgBusinesses)

    println(s"  Users: ${usersDf.count()}")
    println(s"  Reviews: ${reviewsDf.count()}")

    // Apply transformations
    val resultDf = transform(usersDf, reviewsDf, businessesDf)

    // Profile the data
    DataQuality.profile(resultDf, "intermediate.user_activity")

    // Write to Iceberg table
    writeToIceberg(spark, resultDf)
    println(s"  Written to ${Config.Tables.intUserActivity}")
  }

  /**
   * Join users with their review activity.
   */
  def transform(
      usersDf: DataFrame,
      reviewsDf: DataFrame,
      businessesDf: DataFrame
  ): DataFrame = {

    // Join reviews with business categories
    val reviewsWithCategories = reviewsDf
      .join(
        businessesDf.select("business_id", "categories", "city", "state"),
        Seq("business_id"),
        "left"
      )

    // Aggregate review stats per user
    val userReviewStats = reviewsWithCategories
      .groupBy("user_id")
      .agg(
        count("*").as("actual_review_count"),
        avg("stars").as("avg_rating_given"),
        stddev("stars").as("rating_stddev"),
        min("stars").as("min_rating_given"),
        max("stars").as("max_rating_given"),
        sum("useful").as("useful_votes_received"),
        sum("funny").as("funny_votes_received"),
        sum("cool").as("cool_votes_received"),
        min("review_date").as("first_review_date"),
        max("review_date").as("last_review_date"),
        countDistinct("business_id").as("unique_businesses_reviewed"),
        countDistinct("city").as("cities_reviewed"),
        countDistinct("state").as("states_reviewed"),
        avg("text_length").as("avg_review_length"),
        avg("word_count").as("avg_word_count")
      )
      // Calculate activity span
      .withColumn("activity_span_days",
        datediff(col("last_review_date"), col("first_review_date")))
      // Reviews per month
      .withColumn("reviews_per_month",
        when(col("activity_span_days") > 0,
          col("actual_review_count") / (col("activity_span_days") / 30.0))
          .otherwise(col("actual_review_count")))

    // Calculate rating behavior
    val ratingBehavior = reviewsWithCategories
      .groupBy("user_id")
      .agg(
        sum(when(col("stars") === 5, 1).otherwise(0)).as("five_star_count"),
        sum(when(col("stars") === 1, 1).otherwise(0)).as("one_star_count"),
        sum(when(col("stars") >= 4, 1).otherwise(0)).as("positive_reviews"),
        sum(when(col("stars") <= 2, 1).otherwise(0)).as("negative_reviews")
      )

    // Get top category per user
    val userTopCategory = reviewsWithCategories
      .filter(col("categories").isNotNull)
      .withColumn("category_list", split(col("categories"), ",\\s*"))
      .withColumn("category", explode(col("category_list")))
      .groupBy("user_id", "category")
      .count()
      .withColumn("rank", row_number().over(
        Window.partitionBy("user_id").orderBy(col("count").desc)
      ))
      .filter(col("rank") === 1)
      .select(
        col("user_id"),
        col("category").as("top_category"),
        col("count").as("top_category_count")
      )

    // Join all aggregations with user data
    val enrichedDf = usersDf
      .join(userReviewStats, Seq("user_id"), "left")
      .join(ratingBehavior, Seq("user_id"), "left")
      .join(userTopCategory, Seq("user_id"), "left")

      // Coalesce nulls
      .withColumn("actual_review_count", coalesce(col("actual_review_count"), lit(0L)))
      .withColumn("five_star_count", coalesce(col("five_star_count"), lit(0L)))
      .withColumn("one_star_count", coalesce(col("one_star_count"), lit(0L)))
      .withColumn("positive_reviews", coalesce(col("positive_reviews"), lit(0L)))
      .withColumn("negative_reviews", coalesce(col("negative_reviews"), lit(0L)))

      // Calculate reviewer type
      .withColumn("reviewer_type",
        when(col("actual_review_count") >= 100, "Power Reviewer")
          .when(col("actual_review_count") >= 50, "Active Reviewer")
          .when(col("actual_review_count") >= 10, "Regular Reviewer")
          .when(col("actual_review_count") >= 1, "Casual Reviewer")
          .otherwise("No Reviews"))

      // Calculate positivity ratio
      .withColumn("positivity_ratio",
        when(col("actual_review_count") > 0,
          col("positive_reviews").cast("double") / col("actual_review_count"))
          .otherwise(lit(null)))

      // Engagement level
      .withColumn("engagement_level",
        when(col("influence_score") >= 1000, "High")
          .when(col("influence_score") >= 100, "Medium")
          .when(col("influence_score") >= 10, "Low")
          .otherwise("Minimal"))

      // Is elite user
      .withColumn("is_elite", col("elite_years_count") > 0)

      // Add processing timestamp
      .withColumn("_int_processed_at", current_timestamp())

      // Select final columns
      .select(
        col("user_id"),
        col("name"),
        col("yelping_since"),
        col("tenure_days"),
        col("review_count").as("stated_review_count"),
        col("actual_review_count"),
        col("avg_rating_given"),
        col("rating_stddev"),
        col("min_rating_given"),
        col("max_rating_given"),
        col("five_star_count"),
        col("one_star_count"),
        col("positive_reviews"),
        col("negative_reviews"),
        col("positivity_ratio"),
        col("reviewer_type"),
        col("useful_votes_received"),
        col("funny_votes_received"),
        col("cool_votes_received"),
        col("total_votes_received"),
        col("influence_score"),
        col("engagement_level"),
        col("fans"),
        col("friend_count"),
        col("elite_years_count"),
        col("is_elite"),
        col("total_compliments"),
        col("unique_businesses_reviewed"),
        col("cities_reviewed"),
        col("states_reviewed"),
        col("top_category"),
        col("top_category_count"),
        col("avg_review_length"),
        col("avg_word_count"),
        col("first_review_date"),
        col("last_review_date"),
        col("activity_span_days"),
        col("reviews_per_month"),
        col("_int_processed_at")
      )

    enrichedDf
  }

  /**
   * Write to Iceberg table.
   */
  def writeToIceberg(spark: SparkSession, df: DataFrame): Unit = {
    spark.sql(s"""
      CREATE TABLE IF NOT EXISTS ${Config.Tables.intUserActivity} (
        user_id STRING,
        name STRING,
        yelping_since DATE,
        tenure_days INT,
        stated_review_count BIGINT,
        actual_review_count BIGINT,
        avg_rating_given DOUBLE,
        rating_stddev DOUBLE,
        min_rating_given DOUBLE,
        max_rating_given DOUBLE,
        five_star_count BIGINT,
        one_star_count BIGINT,
        positive_reviews BIGINT,
        negative_reviews BIGINT,
        positivity_ratio DOUBLE,
        reviewer_type STRING,
        useful_votes_received BIGINT,
        funny_votes_received BIGINT,
        cool_votes_received BIGINT,
        total_votes_received BIGINT,
        influence_score DOUBLE,
        engagement_level STRING,
        fans BIGINT,
        friend_count INT,
        elite_years_count INT,
        is_elite BOOLEAN,
        total_compliments BIGINT,
        unique_businesses_reviewed BIGINT,
        cities_reviewed BIGINT,
        states_reviewed BIGINT,
        top_category STRING,
        top_category_count BIGINT,
        avg_review_length DOUBLE,
        avg_word_count DOUBLE,
        first_review_date DATE,
        last_review_date DATE,
        activity_span_days INT,
        reviews_per_month DOUBLE,
        _int_processed_at TIMESTAMP
      )
      USING iceberg
    """)

    df.writeTo(Config.Tables.intUserActivity)
      .overwritePartitions()
  }
}
