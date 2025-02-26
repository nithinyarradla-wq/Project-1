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

| Component | Technology | Version |
|-----------|------------|---------|
| Ingestion | Python | 3.11+ |
| Transformation | Apache Spark + Scala | 3.5 / 2.12 |
| Lakehouse | Apache Iceberg + Parquet | 1.4 |
| Dashboard | Streamlit | 1.29+ |
| Build | sbt (Scala), pip (Python) | 1.9+ |

## Project Structure

```
.
├── data/                           # Data files (gitignored)
│   ├── raw/                        # Raw Yelp JSON files
│   └── processed/                  # Ingested Parquet files
├── docs/                           # Documentation
│   └── ARCHITECTURE.md             # Detailed architecture docs
├── ingestion/                      # Python ingestion pipeline
│   ├── config.py                   # Configuration settings
│   ├── schemas.py                  # PyArrow schema definitions
│   ├── download_dataset.py         # Dataset download helper
│   └── ingest.py                   # JSON to Parquet conversion
├── spark-transform/                # Spark/Scala transformations
│   ├── build.sbt                   # sbt build configuration
│   ├── project/                    # sbt project settings
│   └── src/main/scala/com/yelp/analytics/
│       ├── Main.scala              # Pipeline entry point
│       ├── staging/                # Staging transformations
│       ├── intermediate/           # Intermediate transformations
│       ├── marts/                  # Mart transformations
│       └── utils/                  # Utilities and config
├── warehouse/                      # Iceberg configuration
│   ├── catalog.yaml                # Catalog definition
│   ├── init_catalog.sql            # SQL initialization
│   └── maintenance.scala           # Table maintenance
├── dashboard/                      # Streamlit dashboard
│   ├── app.py                      # Main dashboard app
│   ├── config.py                   # Dashboard configuration
│   ├── data_loader.py              # Data loading utilities
│   ├── components/                 # Reusable chart components
│   └── requirements.txt            # Python dependencies
└── README.md
```

## Yelp Dataset

This project uses the [Yelp Open Dataset](https://www.yelp.com/dataset) which includes:

| File | Records | Description |
|------|---------|-------------|
| `business.json` | ~150K | Business information (name, location, categories, ratings) |
| `review.json` | ~7M | User reviews with text, ratings, and votes |
| `user.json` | ~2M | User profiles with activity history |
| `checkin.json` | ~130K | Business check-in timestamps |
| `tip.json` | ~900K | Short tips from users |

## Quick Start

### Prerequisites

- Java 11+ (for Spark)
- Scala 2.12
- sbt 1.9+
- Python 3.11+
- Apache Spark 3.5

### Step 1: Download Yelp Dataset

```bash
# Navigate to ingestion directory
cd ingestion

# Check download instructions
python download_dataset.py

# After downloading from Yelp, extract to data/raw/
tar -xvf yelp_dataset.tar -C ../data/raw/
```

### Step 2: Run Ingestion Pipeline

```bash
# Install Python dependencies
pip install -r requirements.txt

# Convert JSON to Parquet
python ingest.py
```

### Step 3: Run Spark Transformations

```bash
# Navigate to Spark project
cd spark-transform

# Compile and run
sbt run

# Or run specific layer
sbt "run staging"
sbt "run intermediate"
sbt "run marts"
```

### Step 4: Launch Dashboard

```bash
# Navigate to dashboard
cd dashboard

# Install dependencies
pip install -r requirements.txt

# Launch Streamlit
streamlit run app.py
```

The dashboard will open at `http://localhost:8501`

## Data Layers

### Raw Layer (`raw.*`)
- Direct load from JSON files via Python ingestion
- Parquet format for Spark compatibility
- Preserves original schema

### Staging Layer (`staging.*`)
Tables: `businesses`, `reviews`, `users`

- Data type standardization (dates, coordinates)
- Null handling and validation
- Category parsing (string to array)
- Basic data quality columns

### Intermediate Layer (`intermediate.*`)
Tables: `business_reviews`, `user_activity`

- Business + Review aggregations
- User activity enrichment
- Computed metrics (engagement, influence)

### Marts Layer (`marts.*`)
Tables: `business_metrics`, `user_metrics`, `time_series_daily`, `category_metrics`

- Analytics-ready aggregations
- Performance rankings and tiers
- Rolling averages and trends
- Optimized for dashboard queries

## Dashboard Features

- **Overview**: Key metrics, rating distribution, business status
- **Business Analytics**: Filtering by state/category, top performers
- **User Analytics**: Reviewer types, influencer rankings
- **Trends**: Time series analysis, seasonal patterns
- **Categories**: Category comparison, market analysis

## Configuration

### Spark Settings (`spark-transform/src/main/resources/application.conf`)
```hocon
spark {
  master = "local[*]"
  driver-memory = "4g"
  shuffle-partitions = 200
}
```

### Dashboard Settings (`dashboard/config.py`)
```python
PAGE_CONFIG = {
    "page_title": "Yelp Analytics Dashboard",
    "layout": "wide",
}
```

## License

This project uses the Yelp Open Dataset. Please review [Yelp's Dataset Terms](https://www.yelp.com/dataset/documentation/main) before use.
