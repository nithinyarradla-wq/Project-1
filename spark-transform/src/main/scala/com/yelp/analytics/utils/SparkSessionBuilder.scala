package com.yelp.analytics.utils

import org.apache.spark.sql.SparkSession

/**
 * Builder for creating SparkSession with Iceberg configuration.
 */
object SparkSessionBuilder {

  /**
   * Create a SparkSession configured for Iceberg.
   *
   * @param appName Application name
   * @param warehousePath Path to Iceberg warehouse
   * @param master Spark master URL (default: local[*])
   * @return Configured SparkSession
   */
  def build(
      appName: String = "YelpAnalytics",
      warehousePath: String = "warehouse/iceberg",
      master: String = "local[*]"
  ): SparkSession = {

    SparkSession
      .builder()
      .appName(appName)
      .master(master)
      // Iceberg catalog configuration
      .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config("spark.sql.catalog.yelp_catalog", "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.yelp_catalog.type", "hadoop")
      .config("spark.sql.catalog.yelp_catalog.warehouse", warehousePath)
      // Default catalog
      .config("spark.sql.defaultCatalog", "yelp_catalog")
      // Performance settings
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.shuffle.partitions", "200")
      // Iceberg settings
      .config("spark.sql.catalog.yelp_catalog.io-impl", "org.apache.iceberg.io.FileIO")
      .getOrCreate()
  }

  /**
   * Create a SparkSession for local development.
   */
  def buildLocal(appName: String = "YelpAnalytics-Local"): SparkSession = {
    build(
      appName = appName,
      warehousePath = "warehouse/iceberg",
      master = "local[*]"
    )
  }
}
