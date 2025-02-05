"""Schema definitions for Yelp dataset validation."""

import pyarrow as pa

# Business schema
BUSINESS_SCHEMA = pa.schema([
    pa.field("business_id", pa.string(), nullable=False),
    pa.field("name", pa.string()),
    pa.field("address", pa.string()),
    pa.field("city", pa.string()),
    pa.field("state", pa.string()),
    pa.field("postal_code", pa.string()),
    pa.field("latitude", pa.float64()),
    pa.field("longitude", pa.float64()),
    pa.field("stars", pa.float64()),
    pa.field("review_count", pa.int64()),
    pa.field("is_open", pa.int64()),
    pa.field("attributes", pa.string()),  # JSON string
    pa.field("categories", pa.string()),
    pa.field("hours", pa.string()),  # JSON string
])

# Review schema
REVIEW_SCHEMA = pa.schema([
    pa.field("review_id", pa.string(), nullable=False),
    pa.field("user_id", pa.string(), nullable=False),
    pa.field("business_id", pa.string(), nullable=False),
    pa.field("stars", pa.float64()),
    pa.field("useful", pa.int64()),
    pa.field("funny", pa.int64()),
    pa.field("cool", pa.int64()),
    pa.field("text", pa.string()),
    pa.field("date", pa.string()),
])

# User schema
USER_SCHEMA = pa.schema([
    pa.field("user_id", pa.string(), nullable=False),
    pa.field("name", pa.string()),
    pa.field("review_count", pa.int64()),
    pa.field("yelping_since", pa.string()),
    pa.field("useful", pa.int64()),
    pa.field("funny", pa.int64()),
    pa.field("cool", pa.int64()),
    pa.field("elite", pa.string()),
    pa.field("friends", pa.string()),
    pa.field("fans", pa.int64()),
    pa.field("average_stars", pa.float64()),
    pa.field("compliment_hot", pa.int64()),
    pa.field("compliment_more", pa.int64()),
    pa.field("compliment_profile", pa.int64()),
    pa.field("compliment_cute", pa.int64()),
    pa.field("compliment_list", pa.int64()),
    pa.field("compliment_note", pa.int64()),
    pa.field("compliment_plain", pa.int64()),
    pa.field("compliment_cool", pa.int64()),
    pa.field("compliment_funny", pa.int64()),
    pa.field("compliment_writer", pa.int64()),
    pa.field("compliment_photos", pa.int64()),
])

# Checkin schema
CHECKIN_SCHEMA = pa.schema([
    pa.field("business_id", pa.string(), nullable=False),
    pa.field("date", pa.string()),  # Comma-separated dates
])

# Tip schema
TIP_SCHEMA = pa.schema([
    pa.field("user_id", pa.string(), nullable=False),
    pa.field("business_id", pa.string(), nullable=False),
    pa.field("text", pa.string()),
    pa.field("date", pa.string()),
    pa.field("compliment_count", pa.int64()),
])

# Schema mapping
SCHEMAS = {
    "business": BUSINESS_SCHEMA,
    "review": REVIEW_SCHEMA,
    "user": USER_SCHEMA,
    "checkin": CHECKIN_SCHEMA,
    "tip": TIP_SCHEMA,
}
