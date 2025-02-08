package com.yelp.analytics

import com.yelp.analytics.staging.{StagingBusinesses, StagingReviews, StagingUsers}
import com.yelp.analytics.intermediate.{BusinessReviews, UserActivity}
import com.yelp.analytics.marts.{BusinessMetrics, UserMetrics, TimeSeriesDaily, CategoryMetrics}
import com.yelp.analytics.utils.{Config, SparkSessionBuilder}

/**
 * Main entry point for the Yelp Analytics Spark pipeline.
 *
 * Runs the complete transformation pipeline:
 * 1. Staging: Clean and standardize raw data
 * 2. Intermediate: Join and enrich data
 * 3. Marts: Create analytics-ready tables
 */
object Main {

  def main(args: Array[String]): Unit = {
    println("=" * 60)
    println("YELP ANALYTICS PIPELINE")
    println("=" * 60)

    // Parse command line arguments
    val runMode = if (args.nonEmpty) args(0) else "all"

    // Build Spark session
    val spark = SparkSessionBuilder.buildLocal()

    try {
      // Create databases
      createDatabases(spark)

      runMode match {
        case "staging" => runStaging(spark)
        case "intermediate" => runIntermediate(spark)
        case "marts" => runMarts(spark)
        case "all" =>
          runStaging(spark)
          runIntermediate(spark)
          runMarts(spark)
        case _ =>
          println(s"Unknown run mode: $runMode")
          println("Usage: Main [staging|intermediate|marts|all]")
          System.exit(1)
      }

      println("\n" + "=" * 60)
      println("PIPELINE COMPLETED SUCCESSFULLY")
      println("=" * 60)

    } finally {
      spark.stop()
    }
  }

  /**
   * Create Iceberg databases if they don't exist.
   */
  private def createDatabases(spark: org.apache.spark.sql.SparkSession): Unit = {
    import spark.implicits._

    println("\nCreating databases...")

    Seq(
      Config.Databases.raw,
      Config.Databases.staging,
      Config.Databases.intermediate,
      Config.Databases.marts
    ).foreach { db =>
      spark.sql(s"CREATE DATABASE IF NOT EXISTS $db")
      println(s"  Database '$db' ready")
    }
  }

  /**
   * Run staging transformations.
   */
  private def runStaging(spark: org.apache.spark.sql.SparkSession): Unit = {
    println("\n" + "-" * 60)
    println("STAGING LAYER")
    println("-" * 60)

    StagingBusinesses.run(spark)
    StagingReviews.run(spark)
    StagingUsers.run(spark)
  }

  /**
   * Run intermediate transformations.
   */
  private def runIntermediate(spark: org.apache.spark.sql.SparkSession): Unit = {
    println("\n" + "-" * 60)
    println("INTERMEDIATE LAYER")
    println("-" * 60)

    BusinessReviews.run(spark)
    UserActivity.run(spark)
  }

  /**
   * Run mart transformations.
   */
  private def runMarts(spark: org.apache.spark.sql.SparkSession): Unit = {
    println("\n" + "-" * 60)
    println("MARTS LAYER")
    println("-" * 60)

    BusinessMetrics.run(spark)
    UserMetrics.run(spark)
    TimeSeriesDaily.run(spark)
    CategoryMetrics.run(spark)
  }
}
