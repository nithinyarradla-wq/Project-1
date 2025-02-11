package com.yelp.analytics.staging

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import com.yelp.analytics.utils.{Config, DataQuality}

/**
 * Staging transformation for users.
 *
 * Transformations applied:
 * - Parse yelping_since to date
 * - Parse elite years into array
 * - Calculate tenure in days
 * - Parse friends count
 * - Add data quality columns
 */
object StagingUsers {

  /**
   * Run the staging transformation.
   */
  def run(spark: SparkSession): Unit = {
    println("\nProcessing: staging.users")

    // Read raw data
    val rawDf = readRawData(spark)
    println(s"  Read ${rawDf.count()} raw records")

    // Apply transformations
    val stagedDf = transform(rawDf)

    // Profile the data
    DataQuality.profile(stagedDf, "staging.users")

    // Write to Iceberg table
    writeToIceberg(spark, stagedDf)
    println(s"  Written to ${Config.Tables.stgUsers}")
  }

  /**
   * Read raw user data from Parquet.
   */
  def readRawData(spark: SparkSession): DataFrame = {
    spark.read.parquet(Config.RawDataPaths.users)
  }

  /**
   * Apply staging transformations.
   */
  def transform(df: DataFrame): DataFrame = {
    df
      // Standardize IDs and names
      .withColumn("user_id", col("user_id").cast(StringType))
      .withColumn("name", trim(col("name")))

      // Parse yelping_since to date
      .withColumn("yelping_since_date",
        to_date(col("yelping_since"), "yyyy-MM-dd HH:mm:ss"))

      // Calculate tenure in days
      .withColumn("tenure_days",
        datediff(current_date(), col("yelping_since_date")))

      // Parse elite years into array and count
      .withColumn("elite_years_array",
        when(col("elite").isNotNull && col("elite") =!= "",
          split(col("elite"), ","))
          .otherwise(array()))
      .withColumn("elite_years_count", size(col("elite_years_array")))

      // Calculate friend count
      .withColumn("friend_count",
        when(col("friends").isNotNull && col("friends") =!= "None",
          size(split(col("friends"), ",")))
          .otherwise(0))

      // Ensure counts are non-negative
      .withColumn("review_count",
        when(col("review_count") >= 0, col("review_count")).otherwise(0))
      .withColumn("fans",
        when(col("fans") >= 0, col("fans")).otherwise(0))

      // Calculate total compliments
      .withColumn("total_compliments",
        coalesce(col("compliment_hot"), lit(0L)) +
        coalesce(col("compliment_more"), lit(0L)) +
        coalesce(col("compliment_profile"), lit(0L)) +
        coalesce(col("compliment_cute"), lit(0L)) +
        coalesce(col("compliment_list"), lit(0L)) +
        coalesce(col("compliment_note"), lit(0L)) +
        coalesce(col("compliment_plain"), lit(0L)) +
        coalesce(col("compliment_cool"), lit(0L)) +
        coalesce(col("compliment_funny"), lit(0L)) +
        coalesce(col("compliment_writer"), lit(0L)) +
        coalesce(col("compliment_photos"), lit(0L)))

      // Calculate total votes received
      .withColumn("total_votes_received",
        coalesce(col("useful"), lit(0L)) +
        coalesce(col("funny"), lit(0L)) +
        coalesce(col("cool"), lit(0L)))

      // Calculate influence score (simple formula)
      .withColumn("influence_score",
        (col("fans") * 2 + col("total_votes_received") + col("total_compliments")).cast(DoubleType))

      // Validate average_stars
      .withColumn("average_stars",
        when(col("average_stars").between(0, 5), col("average_stars"))
          .otherwise(lit(null).cast(DoubleType)))

      // Add data quality columns
      .withColumn("_stg_processed_at", current_timestamp())

      // Select final columns
      .select(
        col("user_id"),
        col("name"),
        col("review_count"),
        col("yelping_since_date").as("yelping_since"),
        col("tenure_days"),
        col("useful"),
        col("funny"),
        col("cool"),
        col("total_votes_received"),
        col("elite"),
        col("elite_years_array"),
        col("elite_years_count"),
        col("friend_count"),
        col("fans"),
        col("average_stars"),
        col("total_compliments"),
        col("influence_score"),
        col("_stg_processed_at")
      )
  }

  /**
   * Write staged data to Iceberg table.
   */
  def writeToIceberg(spark: SparkSession, df: DataFrame): Unit = {
    // Create table if not exists
    spark.sql(s"""
      CREATE TABLE IF NOT EXISTS ${Config.Tables.stgUsers} (
        user_id STRING,
        name STRING,
        review_count BIGINT,
        yelping_since DATE,
        tenure_days INT,
        useful BIGINT,
        funny BIGINT,
        cool BIGINT,
        total_votes_received BIGINT,
        elite STRING,
        elite_years_array ARRAY<STRING>,
        elite_years_count INT,
        friend_count INT,
        fans BIGINT,
        average_stars DOUBLE,
        total_compliments BIGINT,
        influence_score DOUBLE,
        _stg_processed_at TIMESTAMP
      )
      USING iceberg
    """)

    // Write data (overwrite for full refresh)
    df.writeTo(Config.Tables.stgUsers)
      .overwritePartitions()
  }
}
