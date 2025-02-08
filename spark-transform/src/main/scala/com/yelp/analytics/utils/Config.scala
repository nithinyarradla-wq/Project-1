package com.yelp.analytics.utils

import java.nio.file.{Path, Paths}

/**
 * Configuration settings for the Yelp Analytics pipeline.
 */
object Config {

  // Base paths
  val projectRoot: Path = Paths.get(System.getProperty("user.dir")).getParent
  val dataDir: Path = projectRoot.resolve("data")
  val rawDataDir: Path = dataDir.resolve("processed")  // Parquet files from ingestion
  val warehouseDir: Path = projectRoot.resolve("warehouse/iceberg")

  // Catalog settings
  val catalogName: String = "yelp_catalog"

  // Database names
  object Databases {
    val raw: String = "raw"
    val staging: String = "staging"
    val intermediate: String = "intermediate"
    val marts: String = "marts"
  }

  // Raw data paths (from Python ingestion)
  object RawDataPaths {
    def businesses: String = rawDataDir.resolve("raw_businesses").toString
    def reviews: String = rawDataDir.resolve("raw_reviews").toString
    def users: String = rawDataDir.resolve("raw_users").toString
    def checkins: String = rawDataDir.resolve("raw_checkins").toString
    def tips: String = rawDataDir.resolve("raw_tips").toString
  }

  // Table names
  object Tables {
    // Raw tables
    val rawBusinesses: String = s"${Databases.raw}.businesses"
    val rawReviews: String = s"${Databases.raw}.reviews"
    val rawUsers: String = s"${Databases.raw}.users"
    val rawCheckins: String = s"${Databases.raw}.checkins"
    val rawTips: String = s"${Databases.raw}.tips"

    // Staging tables
    val stgBusinesses: String = s"${Databases.staging}.businesses"
    val stgReviews: String = s"${Databases.staging}.reviews"
    val stgUsers: String = s"${Databases.staging}.users"

    // Intermediate tables
    val intBusinessReviews: String = s"${Databases.intermediate}.business_reviews"
    val intUserActivity: String = s"${Databases.intermediate}.user_activity"

    // Mart tables
    val martBusinessMetrics: String = s"${Databases.marts}.business_metrics"
    val martUserMetrics: String = s"${Databases.marts}.user_metrics"
    val martTimeSeries: String = s"${Databases.marts}.time_series_daily"
    val martCategoryMetrics: String = s"${Databases.marts}.category_metrics"
  }
}
