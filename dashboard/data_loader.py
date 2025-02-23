"""Data loading utilities for the dashboard."""

import pandas as pd
from pathlib import Path
from typing import Optional
import streamlit as st

from config import MART_PATHS, WAREHOUSE_PATH


@st.cache_data(ttl=3600)
def load_parquet_data(table_name: str) -> Optional[pd.DataFrame]:
    """
    Load data from Parquet files.

    Args:
        table_name: Name of the mart table to load

    Returns:
        DataFrame with table data, or None if not found
    """
    path = MART_PATHS.get(table_name)

    if path is None:
        st.warning(f"Unknown table: {table_name}")
        return None

    if not path.exists():
        st.warning(f"Data not found at {path}. Please run the Spark pipeline first.")
        return None

    try:
        # Read all parquet files in the directory
        df = pd.read_parquet(path)
        return df
    except Exception as e:
        st.error(f"Error loading {table_name}: {e}")
        return None


def load_business_metrics() -> Optional[pd.DataFrame]:
    """Load business metrics mart."""
    return load_parquet_data("business_metrics")


def load_user_metrics() -> Optional[pd.DataFrame]:
    """Load user metrics mart."""
    return load_parquet_data("user_metrics")


def load_time_series() -> Optional[pd.DataFrame]:
    """Load time series mart."""
    return load_parquet_data("time_series")


def load_category_metrics() -> Optional[pd.DataFrame]:
    """Load category metrics mart."""
    return load_parquet_data("category_metrics")


def check_data_availability() -> dict:
    """Check which data tables are available."""
    availability = {}
    for table_name, path in MART_PATHS.items():
        availability[table_name] = path.exists()
    return availability


def generate_sample_data() -> dict:
    """Generate sample data for demonstration when real data is unavailable."""
    import numpy as np

    np.random.seed(42)

    # Sample business metrics
    n_businesses = 1000
    states = ["CA", "NY", "TX", "FL", "IL", "PA", "OH", "GA", "NC", "MI"]
    categories = ["Restaurants", "Shopping", "Food", "Beauty & Spas", "Nightlife",
                  "Health & Medical", "Home Services", "Automotive", "Hotels & Travel"]

    business_metrics = pd.DataFrame({
        "business_id": [f"biz_{i}" for i in range(n_businesses)],
        "name": [f"Business {i}" for i in range(n_businesses)],
        "state": np.random.choice(states, n_businesses),
        "city": [f"City_{i % 50}" for i in range(n_businesses)],
        "primary_category": np.random.choice(categories, n_businesses),
        "listed_stars": np.random.choice([1.0, 1.5, 2.0, 2.5, 3.0, 3.5, 4.0, 4.5, 5.0], n_businesses),
        "avg_review_stars": np.random.uniform(1.5, 5.0, n_businesses).round(2),
        "total_reviews": np.random.exponential(50, n_businesses).astype(int),
        "engagement_score": np.random.exponential(100, n_businesses).astype(int),
        "is_open": np.random.choice([True, False], n_businesses, p=[0.85, 0.15]),
        "performance_tier": np.random.choice(["Top 10%", "Top 25%", "Above Average", "Below Average", "Bottom 25%"], n_businesses),
    })

    # Sample user metrics
    n_users = 5000
    user_metrics = pd.DataFrame({
        "user_id": [f"user_{i}" for i in range(n_users)],
        "name": [f"User {i}" for i in range(n_users)],
        "actual_review_count": np.random.exponential(20, n_users).astype(int),
        "avg_rating_given": np.random.uniform(2.5, 5.0, n_users).round(2),
        "influence_score": np.random.exponential(50, n_users).round(2),
        "reviewer_type": np.random.choice(["Power Reviewer", "Active Reviewer", "Regular Reviewer", "Casual Reviewer"], n_users),
        "is_elite": np.random.choice([True, False], n_users, p=[0.05, 0.95]),
    })

    # Sample time series
    dates = pd.date_range("2020-01-01", "2023-12-31", freq="D")
    time_series = pd.DataFrame({
        "review_date": dates,
        "review_count": np.random.poisson(500, len(dates)),
        "avg_rating": np.random.uniform(3.5, 4.2, len(dates)).round(2),
        "unique_reviewers": np.random.poisson(400, len(dates)),
    })
    time_series["review_year"] = time_series["review_date"].dt.year
    time_series["review_month"] = time_series["review_date"].dt.month

    # Sample category metrics
    category_metrics = pd.DataFrame({
        "category": categories,
        "business_count": np.random.exponential(500, len(categories)).astype(int),
        "avg_rating": np.random.uniform(3.2, 4.5, len(categories)).round(2),
        "total_reviews": np.random.exponential(50000, len(categories)).astype(int),
        "category_tier": np.random.choice(["Major", "Large", "Medium", "Small"], len(categories)),
    })

    return {
        "business_metrics": business_metrics,
        "user_metrics": user_metrics,
        "time_series": time_series,
        "category_metrics": category_metrics,
    }
