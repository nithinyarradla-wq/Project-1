package com.yelp.analytics.marts

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import com.yelp.analytics.utils.{Config, DataQuality}

/**
 * Mart: Time Series Daily.
 *
 * Daily aggregated metrics for trend analysis:
 * - Review activity over time
 * - Rating trends
 * - Engagement patterns
 */
object TimeSeriesDaily {

  /**
   * Run the mart transformation.
   */
  def run(spark: SparkSession): Unit = {
    println("\nProcessing: marts.time_series_daily")

    // Read staging data
    val reviewsDf = spark.read.table(Config.Tables.stgReviews)

    println(s"  Input reviews: ${reviewsDf.count()}")

    // Apply transformations
    val resultDf = transform(reviewsDf)

    // Profile the data
    DataQuality.profile(resultDf, "marts.time_series_daily")

    // Write to Iceberg table
    writeToIceberg(spark, resultDf)
    println(s"  Written to ${Config.Tables.martTimeSeries}")
  }

  /**
   * Create time series aggregations.
   */
  def transform(df: DataFrame): DataFrame = {
    // Daily aggregation
    val dailyDf = df
      .filter(col("review_date").isNotNull)
      .groupBy("review_date")
      .agg(
        count("*").as("review_count"),
        countDistinct("user_id").as("unique_reviewers"),
        countDistinct("business_id").as("unique_businesses"),
        avg("stars").as("avg_rating"),
        stddev("stars").as("rating_stddev"),
        sum("useful").as("total_useful_votes"),
        sum("funny").as("total_funny_votes"),
        sum("cool").as("total_cool_votes"),
        avg("text_length").as("avg_review_length"),
        avg("word_count").as("avg_word_count"),
        sum(when(col("stars") === 5, 1).otherwise(0)).as("five_star_count"),
        sum(when(col("stars") === 1, 1).otherwise(0)).as("one_star_count"),
        sum(when(col("stars") >= 4, 1).otherwise(0)).as("positive_count"),
        sum(when(col("stars") <= 2, 1).otherwise(0)).as("negative_count")
      )
      .withColumn("review_year", year(col("review_date")))
      .withColumn("review_month", month(col("review_date")))
      .withColumn("review_day_of_week", dayofweek(col("review_date")))
      .withColumn("is_weekend",
        col("review_day_of_week").isin(1, 7)) // Sunday=1, Saturday=7
      .withColumn("total_votes",
        col("total_useful_votes") + col("total_funny_votes") + col("total_cool_votes"))
      .withColumn("positivity_ratio",
        col("positive_count").cast("double") / col("review_count"))

    // Windows for rolling metrics
    val dateWindow = Window.orderBy("review_date")
    val rolling7Day = dateWindow.rowsBetween(-6, 0)
    val rolling30Day = dateWindow.rowsBetween(-29, 0)

    val withRollingMetrics = dailyDf
      // 7-day rolling averages
      .withColumn("review_count_7d_avg", avg("review_count").over(rolling7Day))
      .withColumn("avg_rating_7d", avg("avg_rating").over(rolling7Day))
      .withColumn("unique_reviewers_7d_avg", avg("unique_reviewers").over(rolling7Day))

      // 30-day rolling averages
      .withColumn("review_count_30d_avg", avg("review_count").over(rolling30Day))
      .withColumn("avg_rating_30d", avg("avg_rating").over(rolling30Day))

      // Day-over-day changes
      .withColumn("prev_day_reviews", lag("review_count", 1).over(dateWindow))
      .withColumn("dod_change",
        when(col("prev_day_reviews") > 0,
          (col("review_count") - col("prev_day_reviews")).cast("double") /
            col("prev_day_reviews") * 100)
          .otherwise(lit(null)))

      // Week-over-week changes
      .withColumn("prev_week_reviews", lag("review_count", 7).over(dateWindow))
      .withColumn("wow_change",
        when(col("prev_week_reviews") > 0,
          (col("review_count") - col("prev_week_reviews")).cast("double") /
            col("prev_week_reviews") * 100)
          .otherwise(lit(null)))

      // Cumulative metrics
      .withColumn("cumulative_reviews", sum("review_count").over(dateWindow))
      .withColumn("cumulative_avg_rating",
        sum(col("avg_rating") * col("review_count")).over(dateWindow) /
          col("cumulative_reviews"))

      // Trend indicator
      .withColumn("trend",
        when(col("dod_change") >= 10, "Strong Growth")
          .when(col("dod_change") >= 0, "Growth")
          .when(col("dod_change") >= -10, "Decline")
          .otherwise("Strong Decline"))

      // Add processing timestamp
      .withColumn("_mart_processed_at", current_timestamp())

      // Select final columns
      .select(
        col("review_date"),
        col("review_year"),
        col("review_month"),
        col("review_day_of_week"),
        col("is_weekend"),

        // Daily counts
        col("review_count"),
        col("unique_reviewers"),
        col("unique_businesses"),

        // Ratings
        col("avg_rating"),
        col("rating_stddev"),
        col("positivity_ratio"),
        col("five_star_count"),
        col("one_star_count"),
        col("positive_count"),
        col("negative_count"),

        // Engagement
        col("total_useful_votes"),
        col("total_funny_votes"),
        col("total_cool_votes"),
        col("total_votes"),

        // Content
        col("avg_review_length"),
        col("avg_word_count"),

        // Rolling averages
        col("review_count_7d_avg"),
        col("avg_rating_7d"),
        col("unique_reviewers_7d_avg"),
        col("review_count_30d_avg"),
        col("avg_rating_30d"),

        // Changes
        col("dod_change"),
        col("wow_change"),
        col("trend"),

        // Cumulative
        col("cumulative_reviews"),
        col("cumulative_avg_rating"),

        // Metadata
        col("_mart_processed_at")
      )
      .orderBy("review_date")

    withRollingMetrics
  }

  /**
   * Write to Iceberg table.
   */
  def writeToIceberg(spark: SparkSession, df: DataFrame): Unit = {
    spark.sql(s"""
      CREATE TABLE IF NOT EXISTS ${Config.Tables.martTimeSeries} (
        review_date DATE,
        review_year INT,
        review_month INT,
        review_day_of_week INT,
        is_weekend BOOLEAN,
        review_count BIGINT,
        unique_reviewers BIGINT,
        unique_businesses BIGINT,
        avg_rating DOUBLE,
        rating_stddev DOUBLE,
        positivity_ratio DOUBLE,
        five_star_count BIGINT,
        one_star_count BIGINT,
        positive_count BIGINT,
        negative_count BIGINT,
        total_useful_votes BIGINT,
        total_funny_votes BIGINT,
        total_cool_votes BIGINT,
        total_votes BIGINT,
        avg_review_length DOUBLE,
        avg_word_count DOUBLE,
        review_count_7d_avg DOUBLE,
        avg_rating_7d DOUBLE,
        unique_reviewers_7d_avg DOUBLE,
        review_count_30d_avg DOUBLE,
        avg_rating_30d DOUBLE,
        dod_change DOUBLE,
        wow_change DOUBLE,
        trend STRING,
        cumulative_reviews BIGINT,
        cumulative_avg_rating DOUBLE,
        _mart_processed_at TIMESTAMP
      )
      USING iceberg
      PARTITIONED BY (review_year, review_month)
    """)

    df.writeTo(Config.Tables.martTimeSeries)
      .overwritePartitions()
  }
}
