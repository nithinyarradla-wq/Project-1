# Yelp Analytics Platform

End-to-end data pipeline for analyzing Yelp's open dataset using modern lakehouse architecture.

## Architecture

```
┌─────────────┐   ┌─────────────────────┐   ┌─────────────────────────┐
│   Ingest    │   │   Transform         │   │   Lakehouse             │
│  (Python)   │ → │   (Spark/Scala)     │ → │   (Iceberg + Parquet)   │
│             │   │                     │   │                         │
│ • Download  │   │ • Staging Layer     │   │ • raw.* tables          │
│ • Validate  │   │ • Intermediate      │   │ • staging.* tables      │
│ • Load JSON │   │ • Marts Layer       │   │ • marts.* tables        │
└─────────────┘   └─────────────────────┘   └───────────┬─────────────┘
                                                        │
                                            ┌───────────▼─────────────┐
                                            │   Dashboard             │
                                            │   (Streamlit)           │
                                            └─────────────────────────┘
```

## Tech Stack

| Component | Technology |
|-----------|------------|
| Ingestion | Python 3.11+ |
| Transformation | Apache Spark 3.5 + Scala 2.12 |
| Lakehouse | Apache Iceberg 1.4 + Parquet |
| Dashboard | Streamlit |
| Build | sbt (Scala), pip (Python) |

## Project Structure

```
.
├── data/                    # Data files
│   ├── raw/                 # Raw Yelp JSON files
│   └── processed/           # Processed Parquet files
├── ingestion/               # Python ingestion scripts
├── spark-transform/         # Spark/Scala transformation project
│   ├── src/main/scala/
│   │   └── com/yelp/analytics/
│   │       ├── staging/     # Staging layer transformations
│   │       ├── intermediate/# Intermediate joins and enrichments
│   │       ├── marts/       # Final analytics tables
│   │       └── utils/       # Shared utilities
│   └── build.sbt
├── warehouse/               # Iceberg catalog and configs
│   └── iceberg/
├── dashboard/               # Streamlit dashboard
│   ├── pages/
│   └── components/
└── README.md
```

## Yelp Dataset

This project uses the [Yelp Open Dataset](https://www.yelp.com/dataset) which includes:

| File | Description | Key Fields |
|------|-------------|------------|
| `business.json` | Business information | business_id, name, city, stars, categories |
| `review.json` | User reviews | review_id, business_id, user_id, stars, text |
| `user.json` | User profiles | user_id, name, review_count, yelping_since |
| `checkin.json` | Check-in data | business_id, date |
| `tip.json` | Tips from users | business_id, user_id, text, date |

## Quick Start

### Prerequisites

- Java 11+
- Scala 2.12
- sbt 1.9+
- Python 3.11+
- Apache Spark 3.5

### 1. Download Yelp Dataset

```bash
cd ingestion
python download_dataset.py
```

### 2. Run Ingestion

```bash
python ingest.py
```

### 3. Run Spark Transformations

```bash
cd spark-transform
sbt run
```

### 4. Launch Dashboard

```bash
cd dashboard
streamlit run app.py
```

## Data Layers

### Raw Layer (`raw.*`)
- Direct load from JSON files
- No transformations applied
- Preserves original schema

### Staging Layer (`staging.*`)
- Data type standardization
- Null handling
- Basic data quality checks

### Intermediate Layer (`intermediate.*`)
- Joins across entities
- Computed columns
- Aggregations

### Marts Layer (`marts.*`)
- Business-ready analytics tables
- Optimized for dashboard queries
- Partitioned by common access patterns

## License

This project uses the Yelp Open Dataset. Please review [Yelp's Dataset Terms](https://www.yelp.com/dataset/documentation/main) before use.
