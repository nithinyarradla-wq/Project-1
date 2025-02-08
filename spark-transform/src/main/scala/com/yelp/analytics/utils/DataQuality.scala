package com.yelp.analytics.utils

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * Data quality utilities for validation and profiling.
 */
object DataQuality {

  /**
   * Profile a DataFrame with basic statistics.
   *
   * @param df DataFrame to profile
   * @param tableName Name of the table for logging
   */
  def profile(df: DataFrame, tableName: String): Unit = {
    val count = df.count()
    val columns = df.columns.length

    println(s"\n=== Data Profile: $tableName ===")
    println(s"Row count: ${"%,d".format(count)}")
    println(s"Column count: $columns")
    println(s"Columns: ${df.columns.mkString(", ")}")

    // Null counts per column
    println("\nNull counts:")
    df.columns.foreach { col =>
      val nullCount = df.filter(df(col).isNull).count()
      val nullPct = if (count > 0) (nullCount.toDouble / count * 100) else 0.0
      println(f"  $col: $nullCount%,d ($nullPct%.1f%%)")
    }
  }

  /**
   * Validate required columns exist.
   *
   * @param df DataFrame to validate
   * @param requiredColumns List of required column names
   * @return True if all columns exist
   */
  def validateColumns(df: DataFrame, requiredColumns: Seq[String]): Boolean = {
    val missingColumns = requiredColumns.filterNot(df.columns.contains)

    if (missingColumns.nonEmpty) {
      println(s"Missing required columns: ${missingColumns.mkString(", ")}")
      false
    } else {
      true
    }
  }

  /**
   * Check for duplicate records based on key columns.
   *
   * @param df DataFrame to check
   * @param keyColumns Columns that form the unique key
   * @return Number of duplicate records
   */
  def checkDuplicates(df: DataFrame, keyColumns: Seq[String]): Long = {
    val totalCount = df.count()
    val distinctCount = df.select(keyColumns.map(col): _*).distinct().count()
    totalCount - distinctCount
  }

  /**
   * Add data quality columns to a DataFrame.
   *
   * @param df DataFrame to enhance
   * @return DataFrame with quality columns
   */
  def addQualityColumns(df: DataFrame): DataFrame = {
    df.withColumn("_dq_ingested_at", current_timestamp())
      .withColumn("_dq_source_file", input_file_name())
  }
}
