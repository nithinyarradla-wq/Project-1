"""Dashboard configuration settings."""

from pathlib import Path

# Project paths
PROJECT_ROOT = Path(__file__).parent.parent
WAREHOUSE_PATH = PROJECT_ROOT / "warehouse" / "iceberg"

# Mart table paths (Parquet files written by Spark)
MART_PATHS = {
    "business_metrics": WAREHOUSE_PATH / "marts" / "business_metrics",
    "user_metrics": WAREHOUSE_PATH / "marts" / "user_metrics",
    "time_series": WAREHOUSE_PATH / "marts" / "time_series_daily",
    "category_metrics": WAREHOUSE_PATH / "marts" / "category_metrics",
}

# Dashboard settings
PAGE_CONFIG = {
    "page_title": "Yelp Analytics Dashboard",
    "page_icon": "📊",
    "layout": "wide",
    "initial_sidebar_state": "expanded",
}

# Color schemes
COLORS = {
    "primary": "#FF4B4B",
    "secondary": "#1F77B4",
    "success": "#28A745",
    "warning": "#FFC107",
    "danger": "#DC3545",
    "rating_5": "#2ECC71",
    "rating_4": "#82E0AA",
    "rating_3": "#F4D03F",
    "rating_2": "#E67E22",
    "rating_1": "#E74C3C",
}

# Rating color map
RATING_COLORS = {
    5: COLORS["rating_5"],
    4: COLORS["rating_4"],
    3: COLORS["rating_3"],
    2: COLORS["rating_2"],
    1: COLORS["rating_1"],
}
