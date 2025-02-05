#!/usr/bin/env python3
"""
Download script for the Yelp Open Dataset.

The Yelp dataset requires agreeing to their terms of service before downloading.
This script provides instructions for manual download and verifies the files.

Dataset URL: https://www.yelp.com/dataset
"""

import sys
from pathlib import Path

from config import RAW_DATA_DIR, YELP_DATASET_FILES


def print_download_instructions():
    """Print instructions for downloading the Yelp dataset."""
    print("=" * 70)
    print("YELP OPEN DATASET DOWNLOAD INSTRUCTIONS")
    print("=" * 70)
    print()
    print("The Yelp Open Dataset requires manual download due to their terms of service.")
    print()
    print("Steps to download:")
    print("-" * 70)
    print("1. Visit: https://www.yelp.com/dataset")
    print("2. Click 'Download Dataset'")
    print("3. Fill out the form and agree to the Dataset License Agreement")
    print("4. Download the JSON dataset (yelp_dataset.tar)")
    print("5. Extract the tar file to the data/raw/ directory")
    print()
    print(f"Expected location: {RAW_DATA_DIR}")
    print()
    print("Expected files after extraction:")
    print("-" * 70)
    for name, filename in YELP_DATASET_FILES.items():
        print(f"  - {filename}")
    print()
    print("After downloading, run this script again to verify the files.")
    print("=" * 70)


def verify_dataset():
    """Verify that all required dataset files exist."""
    print("Verifying Yelp dataset files...")
    print("-" * 50)

    missing_files = []
    found_files = []

    for name, filename in YELP_DATASET_FILES.items():
        filepath = RAW_DATA_DIR / filename
        if filepath.exists():
            size_mb = filepath.stat().st_size / (1024 * 1024)
            found_files.append((name, filename, size_mb))
            print(f"  [OK] {filename} ({size_mb:.1f} MB)")
        else:
            missing_files.append((name, filename))
            print(f"  [MISSING] {filename}")

    print("-" * 50)

    if missing_files:
        print(f"\nMissing {len(missing_files)} file(s). Please download the dataset first.")
        print_download_instructions()
        return False
    else:
        print(f"\nAll {len(found_files)} files verified successfully!")
        total_size = sum(f[2] for f in found_files)
        print(f"Total dataset size: {total_size:.1f} MB")
        return True


def main():
    """Main entry point."""
    print()
    print("Yelp Dataset Download & Verification Tool")
    print("=" * 50)
    print()

    # Check if any files exist
    existing_files = list(RAW_DATA_DIR.glob("yelp_academic_dataset_*.json"))

    if existing_files:
        # Verify existing files
        if verify_dataset():
            print("\nDataset is ready for ingestion!")
            print("Run 'python ingest.py' to process the data.")
            return 0
        else:
            return 1
    else:
        # No files found, print instructions
        print_download_instructions()
        return 1


if __name__ == "__main__":
    sys.exit(main())
