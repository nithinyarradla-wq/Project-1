# Architecture Documentation

## Overview

The Yelp Analytics Platform implements a modern lakehouse architecture using Apache Iceberg as the table format on top of Parquet files. This provides ACID transactions, schema evolution, and time travel capabilities.

## Data Flow

```
                                    ┌─────────────────────────────────────┐
                                    │           Yelp Open Dataset         │
                                    │  (business, review, user, tip, etc) │
                                    └─────────────────┬───────────────────┘
                                                      │
                                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                              INGESTION LAYER                                 │
│                                 (Python)                                     │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐        │
│  │  Download   │  │  Validate   │  │   Parse     │  │   Write     │        │
│  │   Script    │→ │   Schema    │→ │   JSON      │→ │  Parquet    │        │
│  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘        │
└─────────────────────────────────────────────────────────────────────────────┘
                                                      │
                                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                           TRANSFORMATION LAYER                               │
│                            (Spark + Scala)                                   │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                         STAGING LAYER                                │   │
│  │  • Type casting and standardization                                  │   │
│  │  • Null value handling                                               │   │
│  │  • Data quality validation                                           │   │
│  │  • Deduplication                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                    │                                         │
│                                    ▼                                         │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                      INTERMEDIATE LAYER                              │   │
│  │  • Business + Reviews join                                           │   │
│  │  • User activity aggregations                                        │   │
│  │  • Category parsing and normalization                                │   │
│  │  • Temporal feature extraction                                       │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                    │                                         │
│                                    ▼                                         │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                          MARTS LAYER                                 │   │
│  │  • business_metrics: Aggregated business KPIs                        │   │
│  │  • user_metrics: User engagement and activity                        │   │
│  │  • review_analytics: Sentiment and trends                            │   │
│  │  • time_series: Daily/weekly/monthly aggregates                      │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
                                                      │
                                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                              LAKEHOUSE LAYER                                 │
│                          (Apache Iceberg + Parquet)                          │
│                                                                              │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐                │
│  │   raw.* tables │  │ staging.*      │  │  marts.*       │                │
│  │                │  │ tables         │  │  tables        │                │
│  │  • businesses  │  │                │  │                │                │
│  │  • reviews     │  │  • businesses  │  │ • bus_metrics  │                │
│  │  • users       │  │  • reviews     │  │ • user_metrics │                │
│  │  • tips        │  │  • users       │  │ • review_stats │                │
│  │  • checkins    │  │  • tips        │  │ • time_series  │                │
│  └────────────────┘  └────────────────┘  └────────────────┘                │
└─────────────────────────────────────────────────────────────────────────────┘
                                                      │
                                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                            PRESENTATION LAYER                                │
│                              (Streamlit)                                     │
│                                                                              │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐        │
│  │  Overview   │  │  Business   │  │    User     │  │   Trends    │        │
│  │  Dashboard  │  │  Analytics  │  │  Analytics  │  │  Over Time  │        │
│  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘        │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Technology Choices

### Apache Spark + Scala
- **Why Spark**: Distributed processing for handling the full Yelp dataset (several GB)
- **Why Scala**: Native Spark language, type safety, better performance than PySpark

### Apache Iceberg
- **ACID Transactions**: Safe concurrent reads/writes
- **Schema Evolution**: Add/remove columns without rewriting data
- **Time Travel**: Query historical snapshots
- **Partition Evolution**: Change partitioning without rewriting data
- **Hidden Partitioning**: Users don't need to know partition structure

### Parquet
- **Columnar Format**: Efficient for analytical queries
- **Compression**: Significant storage savings
- **Predicate Pushdown**: Skip irrelevant data blocks
- **Schema Preservation**: Self-describing format

### Streamlit
- **Python Native**: Easy integration with PyIceberg/PySpark
- **Interactive**: Real-time filtering and exploration
- **Low Overhead**: No frontend build process required

## Table Schemas

### Raw Layer

```sql
-- raw.businesses
business_id: STRING
name: STRING
address: STRING
city: STRING
state: STRING
postal_code: STRING
latitude: DOUBLE
longitude: DOUBLE
stars: DOUBLE
review_count: LONG
is_open: INT
attributes: MAP<STRING, STRING>
categories: STRING
hours: MAP<STRING, STRING>

-- raw.reviews
review_id: STRING
user_id: STRING
business_id: STRING
stars: DOUBLE
useful: LONG
funny: LONG
cool: LONG
text: STRING
date: STRING

-- raw.users
user_id: STRING
name: STRING
review_count: LONG
yelping_since: STRING
useful: LONG
funny: LONG
cool: LONG
elite: STRING
friends: STRING
fans: LONG
average_stars: DOUBLE
```

### Marts Layer

```sql
-- marts.business_metrics
business_id: STRING
name: STRING
city: STRING
state: STRING
categories: ARRAY<STRING>
avg_rating: DOUBLE
total_reviews: LONG
review_trend: DOUBLE  -- YoY change
sentiment_score: DOUBLE
top_keywords: ARRAY<STRING>

-- marts.user_metrics
user_id: STRING
name: STRING
total_reviews: LONG
avg_rating_given: DOUBLE
influence_score: DOUBLE  -- based on useful/funny/cool votes
elite_years: INT
tenure_days: LONG

-- marts.time_series_daily
date: DATE
total_reviews: LONG
avg_rating: DOUBLE
unique_reviewers: LONG
unique_businesses: LONG
```

## Partitioning Strategy

| Table | Partition Columns | Rationale |
|-------|-------------------|-----------|
| raw.reviews | year(date) | Time-based access patterns |
| staging.reviews | year(date) | Maintain source partitioning |
| marts.time_series | year, month | Dashboard date range queries |
| marts.business_metrics | state | Geographic filtering common |
