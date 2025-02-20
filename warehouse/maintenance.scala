package com.yelp.analytics.maintenance

import org.apache.spark.sql.SparkSession
import com.yelp.analytics.utils.{Config, SparkSessionBuilder}

/**
 * Iceberg table maintenance operations.
 *
 * Run periodically to optimize table performance:
 * - Expire old snapshots
 * - Compact small files
 * - Rewrite manifests
 */
object IcebergMaintenance {

  def main(args: Array[String]): Unit = {
    val spark = SparkSessionBuilder.buildLocal("IcebergMaintenance")

    try {
      println("=" * 60)
      println("ICEBERG TABLE MAINTENANCE")
      println("=" * 60)

      // Get all Iceberg tables
      val tables = Seq(
        Config.Tables.stgBusinesses,
        Config.Tables.stgReviews,
        Config.Tables.stgUsers,
        Config.Tables.intBusinessReviews,
        Config.Tables.intUserActivity,
        Config.Tables.martBusinessMetrics,
        Config.Tables.martUserMetrics,
        Config.Tables.martTimeSeries,
        Config.Tables.martCategoryMetrics
      )

      tables.foreach { tableName =>
        println(s"\nMaintaining: $tableName")
        runMaintenance(spark, tableName)
      }

      println("\n" + "=" * 60)
      println("MAINTENANCE COMPLETED")
      println("=" * 60)

    } finally {
      spark.stop()
    }
  }

  /**
   * Run maintenance on a single table.
   */
  def runMaintenance(spark: SparkSession, tableName: String): Unit = {
    try {
      // Expire old snapshots (keep last 7 days)
      println(s"  Expiring old snapshots...")
      spark.sql(s"""
        CALL yelp_catalog.system.expire_snapshots(
          table => '$tableName',
          older_than => TIMESTAMP '${java.time.LocalDateTime.now().minusDays(7)}'
        )
      """)

      // Rewrite small files
      println(s"  Compacting small files...")
      spark.sql(s"""
        CALL yelp_catalog.system.rewrite_data_files(
          table => '$tableName',
          options => map('target-file-size-bytes', '268435456')
        )
      """)

      // Rewrite manifests
      println(s"  Rewriting manifests...")
      spark.sql(s"""
        CALL yelp_catalog.system.rewrite_manifests(
          table => '$tableName'
        )
      """)

      println(s"  [OK] Maintenance complete for $tableName")

    } catch {
      case e: Exception =>
        println(s"  [WARN] Maintenance failed for $tableName: ${e.getMessage}")
    }
  }

  /**
   * Show table statistics.
   */
  def showTableStats(spark: SparkSession, tableName: String): Unit = {
    println(s"\n=== $tableName ===")

    // Snapshot count
    val snapshots = spark.sql(s"SELECT * FROM $tableName.snapshots")
    println(s"Snapshots: ${snapshots.count()}")

    // File count and size
    val files = spark.sql(s"SELECT * FROM $tableName.files")
    val fileCount = files.count()
    val totalSize = files.selectExpr("sum(file_size_in_bytes)").first().getLong(0)
    println(s"Files: $fileCount")
    println(s"Total Size: ${totalSize / 1024 / 1024} MB")
  }
}
