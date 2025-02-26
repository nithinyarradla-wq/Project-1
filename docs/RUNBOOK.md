# Runbook: Yelp Analytics Platform

This document provides operational guidance for running and maintaining the Yelp Analytics Platform.

## Table of Contents

1. [Initial Setup](#initial-setup)
2. [Running the Pipeline](#running-the-pipeline)
3. [Troubleshooting](#troubleshooting)
4. [Maintenance](#maintenance)
5. [Monitoring](#monitoring)

---

## Initial Setup

### Environment Setup

```bash
# 1. Clone the repository
git clone <repository-url>
cd yelp-analytics

# 2. Set up Python environment (for ingestion and dashboard)
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r ingestion/requirements.txt
pip install -r dashboard/requirements.txt

# 3. Verify Java and Spark installation
java -version   # Should be 11+
spark-shell --version  # Should be 3.5+

# 4. Verify sbt installation
sbt --version  # Should be 1.9+
```

### Dataset Setup

1. Visit https://www.yelp.com/dataset
2. Download the JSON dataset
3. Extract to `data/raw/`:
   ```bash
   tar -xvf yelp_dataset.tar -C data/raw/
   ```
4. Verify files:
   ```bash
   ls -la data/raw/
   # Should see: yelp_academic_dataset_business.json, etc.
   ```

---

## Running the Pipeline

### Full Pipeline Run

```bash
# Step 1: Ingest raw data (JSON → Parquet)
cd ingestion
python ingest.py
# Expected output: ~5-10 minutes for full dataset

# Step 2: Run Spark transformations
cd ../spark-transform
sbt "run all"
# Expected output: ~15-30 minutes depending on hardware

# Step 3: Launch dashboard
cd ../dashboard
streamlit run app.py
```

### Partial Runs

```bash
# Run only staging layer
sbt "run staging"

# Run only intermediate layer (requires staging)
sbt "run intermediate"

# Run only marts layer (requires intermediate)
sbt "run marts"

# Ingest single dataset
python ingest.py --dataset business
python ingest.py --dataset review
```

### Running with Custom Settings

```bash
# Custom batch size for ingestion
python ingest.py --batch-size 50000

# Custom Spark memory
sbt -J-Xmx8g run

# Dashboard on different port
streamlit run app.py --server.port 8080
```

---

## Troubleshooting

### Common Issues

#### Out of Memory (Spark)

**Symptoms**: `java.lang.OutOfMemoryError` or slow processing

**Solution**:
```bash
# Increase driver memory
sbt -J-Xmx8g run

# Or modify build.sbt:
Compile / run / javaOptions ++= Seq("-Xmx8g")
```

#### Ingestion Fails on Large Files

**Symptoms**: Memory error during JSON parsing

**Solution**:
```bash
# Reduce batch size
python ingest.py --batch-size 25000
```

#### Dashboard Shows No Data

**Symptoms**: "No data available" messages

**Solutions**:
1. Check if pipeline ran successfully:
   ```bash
   ls warehouse/iceberg/marts/
   ```
2. Enable demo mode in sidebar
3. Re-run Spark transformations

#### Spark Can't Find Tables

**Symptoms**: `Table not found` errors

**Solution**:
```bash
# Initialize databases first
spark-sql -e "CREATE DATABASE IF NOT EXISTS raw"
spark-sql -e "CREATE DATABASE IF NOT EXISTS staging"
spark-sql -e "CREATE DATABASE IF NOT EXISTS intermediate"
spark-sql -e "CREATE DATABASE IF NOT EXISTS marts"
```

### Log Locations

- Spark logs: `spark-transform/target/` and console output
- Ingestion logs: Console output
- Dashboard logs: Console output

---

## Maintenance

### Iceberg Table Maintenance

Run periodically to optimize storage and query performance:

```bash
# Using Spark SQL
spark-sql

# Expire old snapshots (keep last 7 days)
CALL yelp_catalog.system.expire_snapshots(
  table => 'marts.business_metrics',
  older_than => TIMESTAMP '2024-01-01'
);

# Compact small files
CALL yelp_catalog.system.rewrite_data_files(
  table => 'marts.business_metrics'
);

# Rewrite manifests
CALL yelp_catalog.system.rewrite_manifests(
  table => 'marts.business_metrics'
);
```

### Data Refresh

For a full refresh of all data:

```bash
# 1. Clear processed data
rm -rf data/processed/*

# 2. Clear warehouse
rm -rf warehouse/iceberg/*

# 3. Re-run pipeline
python ingestion/ingest.py
cd spark-transform && sbt run
```

### Backup

```bash
# Backup Iceberg warehouse
tar -czvf warehouse-backup-$(date +%Y%m%d).tar.gz warehouse/iceberg/

# Backup processed data
tar -czvf processed-backup-$(date +%Y%m%d).tar.gz data/processed/
```

---

## Monitoring

### Pipeline Health Checks

```bash
# Check data freshness
ls -la warehouse/iceberg/marts/business_metrics/

# Count records in marts
spark-sql -e "SELECT COUNT(*) FROM marts.business_metrics"
spark-sql -e "SELECT COUNT(*) FROM marts.user_metrics"
spark-sql -e "SELECT COUNT(*) FROM marts.time_series_daily"

# Check for data quality issues
spark-sql -e "SELECT COUNT(*) FROM staging.reviews WHERE stars IS NULL"
```

### Dashboard Health

```bash
# Check if dashboard is running
curl http://localhost:8501/_stcore/health

# Check data availability
python -c "from dashboard.data_loader import check_data_availability; print(check_data_availability())"
```

### Resource Monitoring

During Spark runs:
- Monitor memory: `htop` or `top`
- Monitor disk: `df -h`
- Spark UI: `http://localhost:4040` (when running)

---

## Support

For issues:
1. Check this runbook
2. Review logs
3. Consult ARCHITECTURE.md for design details
