package com.yelp.analytics.staging

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import com.yelp.analytics.utils.{Config, DataQuality}

/**
 * Staging transformation for reviews.
 *
 * Transformations applied:
 * - Parse date strings to date type
 * - Extract year/month for partitioning
 * - Validate star ratings
 * - Clean text content
 * - Add data quality columns
 */
object StagingReviews {

  /**
   * Run the staging transformation.
   */
  def run(spark: SparkSession): Unit = {
    println("\nProcessing: staging.reviews")

    // Read raw data
    val rawDf = readRawData(spark)
    println(s"  Read ${rawDf.count()} raw records")

    // Apply transformations
    val stagedDf = transform(rawDf)

    // Profile the data
    DataQuality.profile(stagedDf, "staging.reviews")

    // Write to Iceberg table
    writeToIceberg(spark, stagedDf)
    println(s"  Written to ${Config.Tables.stgReviews}")
  }

  /**
   * Read raw review data from Parquet.
   */
  def readRawData(spark: SparkSession): DataFrame = {
    spark.read.parquet(Config.RawDataPaths.reviews)
  }

  /**
   * Apply staging transformations.
   */
  def transform(df: DataFrame): DataFrame = {
    df
      // Standardize IDs
      .withColumn("review_id", col("review_id").cast(StringType))
      .withColumn("user_id", col("user_id").cast(StringType))
      .withColumn("business_id", col("business_id").cast(StringType))

      // Parse date and extract components
      .withColumn("review_date", to_date(col("date"), "yyyy-MM-dd HH:mm:ss"))
      .withColumn("review_year", year(col("review_date")))
      .withColumn("review_month", month(col("review_date")))
      .withColumn("review_day_of_week", dayofweek(col("review_date")))

      // Validate stars (1-5 range)
      .withColumn("stars",
        when(col("stars").between(1, 5), col("stars"))
          .otherwise(lit(null).cast(DoubleType)))

      // Ensure vote counts are non-negative
      .withColumn("useful", when(col("useful") >= 0, col("useful")).otherwise(0))
      .withColumn("funny", when(col("funny") >= 0, col("funny")).otherwise(0))
      .withColumn("cool", when(col("cool") >= 0, col("cool")).otherwise(0))

      // Calculate total votes
      .withColumn("total_votes", col("useful") + col("funny") + col("cool"))

      // Clean text (trim whitespace)
      .withColumn("text", trim(col("text")))

      // Calculate text length
      .withColumn("text_length", length(col("text")))

      // Calculate word count (approximate)
      .withColumn("word_count",
        when(col("text").isNotNull, size(split(col("text"), "\\s+")))
          .otherwise(0))

      // Add data quality columns
      .withColumn("_stg_processed_at", current_timestamp())

      // Select final columns
      .select(
        col("review_id"),
        col("user_id"),
        col("business_id"),
        col("stars"),
        col("review_date"),
        col("review_year"),
        col("review_month"),
        col("review_day_of_week"),
        col("useful"),
        col("funny"),
        col("cool"),
        col("total_votes"),
        col("text"),
        col("text_length"),
        col("word_count"),
        col("_stg_processed_at")
      )
  }

  /**
   * Write staged data to Iceberg table.
   */
  def writeToIceberg(spark: SparkSession, df: DataFrame): Unit = {
    // Create table if not exists
    spark.sql(s"""
      CREATE TABLE IF NOT EXISTS ${Config.Tables.stgReviews} (
        review_id STRING,
        user_id STRING,
        business_id STRING,
        stars DOUBLE,
        review_date DATE,
        review_year INT,
        review_month INT,
        review_day_of_week INT,
        useful BIGINT,
        funny BIGINT,
        cool BIGINT,
        total_votes BIGINT,
        text STRING,
        text_length INT,
        word_count INT,
        _stg_processed_at TIMESTAMP
      )
      USING iceberg
      PARTITIONED BY (review_year)
    """)

    // Write data (overwrite for full refresh)
    df.writeTo(Config.Tables.stgReviews)
      .overwritePartitions()
  }
}
