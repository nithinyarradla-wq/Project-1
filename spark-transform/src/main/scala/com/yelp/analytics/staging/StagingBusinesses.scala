package com.yelp.analytics.staging

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import com.yelp.analytics.utils.{Config, DataQuality}

/**
 * Staging transformation for businesses.
 *
 * Transformations applied:
 * - Parse and validate coordinates
 * - Standardize state codes
 * - Parse categories into array
 * - Handle null values
 * - Add data quality columns
 */
object StagingBusinesses {

  /**
   * Run the staging transformation.
   */
  def run(spark: SparkSession): Unit = {
    println("\nProcessing: staging.businesses")

    // Read raw data
    val rawDf = readRawData(spark)
    println(s"  Read ${rawDf.count()} raw records")

    // Apply transformations
    val stagedDf = transform(rawDf)

    // Profile the data
    DataQuality.profile(stagedDf, "staging.businesses")

    // Write to Iceberg table
    writeToIceberg(spark, stagedDf)
    println(s"  Written to ${Config.Tables.stgBusinesses}")
  }

  /**
   * Read raw business data from Parquet.
   */
  def readRawData(spark: SparkSession): DataFrame = {
    spark.read.parquet(Config.RawDataPaths.businesses)
  }

  /**
   * Apply staging transformations.
   */
  def transform(df: DataFrame): DataFrame = {
    df
      // Standardize column types
      .withColumn("business_id", col("business_id").cast(StringType))
      .withColumn("name", trim(col("name")))
      .withColumn("address", trim(col("address")))
      .withColumn("city", initcap(trim(col("city"))))
      .withColumn("state", upper(trim(col("state"))))
      .withColumn("postal_code", trim(col("postal_code")))

      // Validate and clean coordinates
      .withColumn("latitude",
        when(col("latitude").between(-90, 90), col("latitude"))
          .otherwise(lit(null).cast(DoubleType)))
      .withColumn("longitude",
        when(col("longitude").between(-180, 180), col("longitude"))
          .otherwise(lit(null).cast(DoubleType)))

      // Ensure stars is within valid range
      .withColumn("stars",
        when(col("stars").between(0, 5), col("stars"))
          .otherwise(lit(null).cast(DoubleType)))

      // Parse categories into array
      .withColumn("categories_array",
        when(col("categories").isNotNull,
          split(col("categories"), ",\\s*"))
          .otherwise(array()))

      // Convert is_open to boolean
      .withColumn("is_open_bool", col("is_open") === 1)

      // Add data quality columns
      .withColumn("_stg_processed_at", current_timestamp())

      // Select final columns
      .select(
        col("business_id"),
        col("name"),
        col("address"),
        col("city"),
        col("state"),
        col("postal_code"),
        col("latitude"),
        col("longitude"),
        col("stars"),
        col("review_count"),
        col("is_open_bool").as("is_open"),
        col("categories"),
        col("categories_array"),
        col("attributes"),
        col("hours"),
        col("_stg_processed_at")
      )
  }

  /**
   * Write staged data to Iceberg table.
   */
  def writeToIceberg(spark: SparkSession, df: DataFrame): Unit = {
    // Create table if not exists
    spark.sql(s"""
      CREATE TABLE IF NOT EXISTS ${Config.Tables.stgBusinesses} (
        business_id STRING,
        name STRING,
        address STRING,
        city STRING,
        state STRING,
        postal_code STRING,
        latitude DOUBLE,
        longitude DOUBLE,
        stars DOUBLE,
        review_count BIGINT,
        is_open BOOLEAN,
        categories STRING,
        categories_array ARRAY<STRING>,
        attributes STRING,
        hours STRING,
        _stg_processed_at TIMESTAMP
      )
      USING iceberg
      PARTITIONED BY (state)
    """)

    // Write data (overwrite for full refresh)
    df.writeTo(Config.Tables.stgBusinesses)
      .overwritePartitions()
  }
}
