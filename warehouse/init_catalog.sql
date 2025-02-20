-- Iceberg Catalog Initialization Script
-- Run this in Spark SQL to initialize the catalog structure

-- ============================================
-- Create Databases
-- ============================================

CREATE DATABASE IF NOT EXISTS raw
COMMENT 'Raw data from Yelp dataset ingestion';

CREATE DATABASE IF NOT EXISTS staging
COMMENT 'Cleaned and standardized data';

CREATE DATABASE IF NOT EXISTS intermediate
COMMENT 'Joined and enriched data';

CREATE DATABASE IF NOT EXISTS marts
COMMENT 'Analytics-ready tables optimized for dashboards';

-- ============================================
-- Show Databases
-- ============================================

SHOW DATABASES;

-- ============================================
-- Example Queries for Verification
-- ============================================

-- List all tables in marts
-- SHOW TABLES IN marts;

-- Describe a table
-- DESCRIBE TABLE EXTENDED marts.business_metrics;

-- Check table history (Iceberg feature)
-- SELECT * FROM marts.business_metrics.history;

-- Check snapshots (Iceberg feature)
-- SELECT * FROM marts.business_metrics.snapshots;

-- Time travel query (Iceberg feature)
-- SELECT * FROM marts.business_metrics VERSION AS OF 'timestamp';
