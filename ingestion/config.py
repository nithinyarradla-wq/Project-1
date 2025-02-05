"""Configuration settings for the ingestion pipeline."""

import os
from pathlib import Path

# Base directories
PROJECT_ROOT = Path(__file__).parent.parent
DATA_DIR = PROJECT_ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
PROCESSED_DATA_DIR = DATA_DIR / "processed"

# Yelp dataset files
YELP_DATASET_FILES = {
    "business": "yelp_academic_dataset_business.json",
    "review": "yelp_academic_dataset_review.json",
    "user": "yelp_academic_dataset_user.json",
    "checkin": "yelp_academic_dataset_checkin.json",
    "tip": "yelp_academic_dataset_tip.json",
}

# Output parquet paths
PARQUET_OUTPUTS = {
    "business": PROCESSED_DATA_DIR / "raw_businesses",
    "review": PROCESSED_DATA_DIR / "raw_reviews",
    "user": PROCESSED_DATA_DIR / "raw_users",
    "checkin": PROCESSED_DATA_DIR / "raw_checkins",
    "tip": PROCESSED_DATA_DIR / "raw_tips",
}

# Processing settings
BATCH_SIZE = 100_000  # Number of records to process at a time
COMPRESSION = "snappy"  # Parquet compression codec

# Ensure directories exist
RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)
