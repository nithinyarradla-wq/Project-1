#!/usr/bin/env python3
"""
Ingestion pipeline for the Yelp Open Dataset.

This script reads raw JSON files from the Yelp dataset and converts them
to Parquet format for efficient processing by Spark.

Usage:
    python ingest.py [--dataset DATASET] [--batch-size BATCH_SIZE]

Examples:
    python ingest.py                    # Process all datasets
    python ingest.py --dataset business # Process only businesses
    python ingest.py --batch-size 50000 # Custom batch size
"""

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Generator, Optional

import pyarrow as pa
import pyarrow.parquet as pq
from tqdm import tqdm

from config import (
    BATCH_SIZE,
    COMPRESSION,
    PARQUET_OUTPUTS,
    RAW_DATA_DIR,
    YELP_DATASET_FILES,
)
from schemas import SCHEMAS


def count_lines(filepath: Path) -> int:
    """Count the number of lines in a file efficiently."""
    count = 0
    with open(filepath, "rb") as f:
        for _ in f:
            count += 1
    return count


def read_json_lines(filepath: Path, batch_size: int) -> Generator[list[dict], None, None]:
    """Read JSON lines file in batches."""
    batch = []
    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                record = json.loads(line)
                batch.append(record)
                if len(batch) >= batch_size:
                    yield batch
                    batch = []
    if batch:
        yield batch


def normalize_record(record: dict, dataset_type: str) -> dict:
    """Normalize a record to match the expected schema."""
    schema = SCHEMAS[dataset_type]
    normalized = {}

    for field in schema:
        field_name = field.name
        value = record.get(field_name)

        # Convert complex types to JSON strings
        if field_name in ("attributes", "hours") and isinstance(value, dict):
            value = json.dumps(value) if value else None

        normalized[field_name] = value

    return normalized


def ingest_dataset(
    dataset_type: str,
    batch_size: int = BATCH_SIZE,
    show_progress: bool = True,
) -> dict:
    """
    Ingest a single dataset from JSON to Parquet.

    Args:
        dataset_type: One of 'business', 'review', 'user', 'checkin', 'tip'
        batch_size: Number of records to process at a time
        show_progress: Whether to show progress bar

    Returns:
        Dictionary with ingestion statistics
    """
    if dataset_type not in YELP_DATASET_FILES:
        raise ValueError(f"Unknown dataset type: {dataset_type}")

    input_file = RAW_DATA_DIR / YELP_DATASET_FILES[dataset_type]
    output_path = PARQUET_OUTPUTS[dataset_type]
    schema = SCHEMAS[dataset_type]

    if not input_file.exists():
        raise FileNotFoundError(f"Input file not found: {input_file}")

    # Count total lines for progress bar
    total_lines = count_lines(input_file) if show_progress else 0

    # Ensure output directory exists
    output_path.mkdir(parents=True, exist_ok=True)

    stats = {
        "dataset": dataset_type,
        "input_file": str(input_file),
        "output_path": str(output_path),
        "total_records": 0,
        "batches_written": 0,
        "start_time": time.time(),
    }

    print(f"\nIngesting {dataset_type} dataset...")
    print(f"  Input: {input_file}")
    print(f"  Output: {output_path}")

    # Process in batches
    pbar = tqdm(total=total_lines, desc=f"Processing {dataset_type}", disable=not show_progress)

    for batch_idx, batch in enumerate(read_json_lines(input_file, batch_size)):
        # Normalize records
        normalized_batch = [normalize_record(r, dataset_type) for r in batch]

        # Convert to PyArrow table
        table = pa.Table.from_pylist(normalized_batch, schema=schema)

        # Write to parquet file
        output_file = output_path / f"part-{batch_idx:05d}.parquet"
        pq.write_table(table, output_file, compression=COMPRESSION)

        stats["total_records"] += len(batch)
        stats["batches_written"] += 1
        pbar.update(len(batch))

    pbar.close()

    stats["end_time"] = time.time()
    stats["duration_seconds"] = stats["end_time"] - stats["start_time"]

    print(f"  Records processed: {stats['total_records']:,}")
    print(f"  Batches written: {stats['batches_written']}")
    print(f"  Duration: {stats['duration_seconds']:.1f}s")

    return stats


def ingest_all(batch_size: int = BATCH_SIZE) -> list[dict]:
    """Ingest all Yelp datasets."""
    all_stats = []

    print("=" * 60)
    print("YELP DATASET INGESTION PIPELINE")
    print("=" * 60)

    total_start = time.time()

    for dataset_type in YELP_DATASET_FILES.keys():
        input_file = RAW_DATA_DIR / YELP_DATASET_FILES[dataset_type]

        if not input_file.exists():
            print(f"\nSkipping {dataset_type}: file not found")
            continue

        try:
            stats = ingest_dataset(dataset_type, batch_size)
            all_stats.append(stats)
        except Exception as e:
            print(f"\nError processing {dataset_type}: {e}")
            continue

    total_duration = time.time() - total_start
    total_records = sum(s["total_records"] for s in all_stats)

    print("\n" + "=" * 60)
    print("INGESTION COMPLETE")
    print("=" * 60)
    print(f"Total datasets processed: {len(all_stats)}")
    print(f"Total records ingested: {total_records:,}")
    print(f"Total duration: {total_duration:.1f}s")
    print("=" * 60)

    return all_stats


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Ingest Yelp dataset from JSON to Parquet"
    )
    parser.add_argument(
        "--dataset",
        choices=list(YELP_DATASET_FILES.keys()),
        help="Specific dataset to ingest (default: all)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=BATCH_SIZE,
        help=f"Batch size for processing (default: {BATCH_SIZE:,})",
    )

    args = parser.parse_args()

    if args.dataset:
        ingest_dataset(args.dataset, args.batch_size)
    else:
        ingest_all(args.batch_size)

    return 0


if __name__ == "__main__":
    sys.exit(main())
