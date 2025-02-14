package com.yelp.analytics.intermediate

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import com.yelp.analytics.utils.{Config, DataQuality}

/**
 * Intermediate transformation: Business Reviews.
 *
 * Joins businesses with their reviews to create an enriched view:
 * - Business details with review aggregations
 * - Review details with business context
 * - Temporal analysis columns
 */
object BusinessReviews {

  /**
   * Run the intermediate transformation.
   */
  def run(spark: SparkSession): Unit = {
    println("\nProcessing: intermediate.business_reviews")

    // Read staging data
    val businessesDf = spark.read.table(Config.Tables.stgBusinesses)
    val reviewsDf = spark.read.table(Config.Tables.stgReviews)

    println(s"  Businesses: ${businessesDf.count()}")
    println(s"  Reviews: ${reviewsDf.count()}")

    // Apply transformations
    val resultDf = transform(businessesDf, reviewsDf)

    // Profile the data
    DataQuality.profile(resultDf, "intermediate.business_reviews")

    // Write to Iceberg table
    writeToIceberg(spark, resultDf)
    println(s"  Written to ${Config.Tables.intBusinessReviews}")
  }

  /**
   * Join businesses with reviews and compute aggregations.
   */
  def transform(businessesDf: DataFrame, reviewsDf: DataFrame): DataFrame = {
    // Window for review ranking within each business
    val businessWindow = Window.partitionBy("business_id").orderBy(col("review_date").desc)

    // Aggregate review stats per business
    val reviewAggDf = reviewsDf
      .groupBy("business_id")
      .agg(
        count("*").as("total_reviews"),
        avg("stars").as("avg_review_stars"),
        stddev("stars").as("stddev_stars"),
        sum("useful").as("total_useful_votes"),
        sum("funny").as("total_funny_votes"),
        sum("cool").as("total_cool_votes"),
        avg("text_length").as("avg_review_length"),
        avg("word_count").as("avg_word_count"),
        min("review_date").as("first_review_date"),
        max("review_date").as("last_review_date"),
        countDistinct("user_id").as("unique_reviewers")
      )
      // Calculate review span in days
      .withColumn("review_span_days",
        datediff(col("last_review_date"), col("first_review_date")))
      // Calculate reviews per month (average)
      .withColumn("reviews_per_month",
        when(col("review_span_days") > 0,
          col("total_reviews") / (col("review_span_days") / 30.0))
          .otherwise(col("total_reviews")))

    // Join businesses with aggregated reviews
    val enrichedDf = businessesDf
      .join(reviewAggDf, Seq("business_id"), "left")
      .withColumn("total_reviews", coalesce(col("total_reviews"), lit(0L)))
      .withColumn("has_reviews", col("total_reviews") > 0)

      // Calculate rating difference (listed vs actual)
      .withColumn("rating_difference",
        when(col("avg_review_stars").isNotNull,
          col("stars") - col("avg_review_stars"))
          .otherwise(lit(null)))

      // Rating category
      .withColumn("rating_category",
        when(col("stars") >= 4.5, "Excellent")
          .when(col("stars") >= 4.0, "Very Good")
          .when(col("stars") >= 3.5, "Good")
          .when(col("stars") >= 3.0, "Average")
          .when(col("stars") >= 2.0, "Below Average")
          .otherwise("Poor"))

      // Engagement score
      .withColumn("engagement_score",
        coalesce(col("total_useful_votes"), lit(0L)) +
        coalesce(col("total_funny_votes"), lit(0L)) +
        coalesce(col("total_cool_votes"), lit(0L)))

      // Add processing timestamp
      .withColumn("_int_processed_at", current_timestamp())

      // Select final columns
      .select(
        col("business_id"),
        col("name"),
        col("city"),
        col("state"),
        col("postal_code"),
        col("latitude"),
        col("longitude"),
        col("stars").as("listed_stars"),
        col("avg_review_stars"),
        col("rating_difference"),
        col("rating_category"),
        col("stddev_stars"),
        col("is_open"),
        col("categories"),
        col("categories_array"),
        col("total_reviews"),
        col("has_reviews"),
        col("unique_reviewers"),
        col("avg_review_length"),
        col("avg_word_count"),
        col("total_useful_votes"),
        col("total_funny_votes"),
        col("total_cool_votes"),
        col("engagement_score"),
        col("first_review_date"),
        col("last_review_date"),
        col("review_span_days"),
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
      CREATE TABLE IF NOT EXISTS ${Config.Tables.intBusinessReviews} (
        business_id STRING,
        name STRING,
        city STRING,
        state STRING,
        postal_code STRING,
        latitude DOUBLE,
        longitude DOUBLE,
        listed_stars DOUBLE,
        avg_review_stars DOUBLE,
        rating_difference DOUBLE,
        rating_category STRING,
        stddev_stars DOUBLE,
        is_open BOOLEAN,
        categories STRING,
        categories_array ARRAY<STRING>,
        total_reviews BIGINT,
        has_reviews BOOLEAN,
        unique_reviewers BIGINT,
        avg_review_length DOUBLE,
        avg_word_count DOUBLE,
        total_useful_votes BIGINT,
        total_funny_votes BIGINT,
        total_cool_votes BIGINT,
        engagement_score BIGINT,
        first_review_date DATE,
        last_review_date DATE,
        review_span_days INT,
        reviews_per_month DOUBLE,
        _int_processed_at TIMESTAMP
      )
      USING iceberg
      PARTITIONED BY (state)
    """)

    df.writeTo(Config.Tables.intBusinessReviews)
      .overwritePartitions()
  }
}
