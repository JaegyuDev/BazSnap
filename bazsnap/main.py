#!/usr/bin/env python3
"""
Long-running Hypixel Bazaar data collector for EC2
Stores data as compressed JSON files organized by month
"""

import json
import logging
import time
import signal
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, List, Dict, Any
import zstandard as zstd

from bazpy import BazaarClient
from bazpy.exceptions import BazaarError


class BazaarCollector:
    # this seems useless ftmp
    def __init__(
            self,
            api_key: Optional[str] = None,
            data_dir: str = "bazaar_data",
            collection_interval: int = 900,  # 15 minutes
            compression_level: int = 3
    ):
        self.client = BazaarClient(api_key=api_key)
        self.data_dir = Path(data_dir)
        self.collection_interval = collection_interval
        self.compression_level = compression_level
        self.running = True

        self.previous_timestamp = 0

        with open('bazaar.dict', 'rb') as f:
            dict_data = f.read()
            self.zstd_dict = zstd.ZstdCompressionDict(dict_data)

        # Create data directory
        self.data_dir.mkdir(exist_ok=True)

        # Setup logging
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler(self.data_dir / 'collector.log'),
                logging.StreamHandler()
            ]
        )
        self.logger = logging.getLogger(__name__)

        # Setup graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _signal_handler(self, signum, frame):
        self.logger.info(f"Received signal {signum}, shutting down gracefully...")
        self.running = False

    def _get_month_dir(self, timestamp: datetime) -> Path:
        """Get the directory path for a given month"""
        month_str = timestamp.strftime("%Y_%m")
        return self.data_dir / month_str

    def _get_file_path(self, timestamp: datetime) -> Path:
        """Get the file path for a given timestamp"""
        month_dir = self._get_month_dir(timestamp)
        filename = timestamp.strftime("%Y%m%d_%H%M%S.json.zst")
        return month_dir / filename

    def _save_compressed_json(self, data: Dict[str, Any], file_path: Path) -> tuple[int, int]:
        """Save data as compressed JSON file using pre-trained dictionary"""
        # Ensure directory exists
        file_path.parent.mkdir(exist_ok=True)

        # Convert to JSON and compress
        json_str = json.dumps(data, separators=(',', ':'))  # Compact JSON
        json_bytes = json_str.encode('utf-8')

        # Compress and save with dictionary
        with open(file_path, "wb") as f:
            cctx = zstd.ZstdCompressor(level=self.compression_level, dict_data=self.zstd_dict)
            with cctx.stream_writer(f) as zw:
                zw.write(json_bytes)

        compressed_size = file_path.stat().st_size
        return len(json_bytes), compressed_size

    def _load_compressed_json(self, file_path: Path) -> Dict[str, Any]:
        """Load data from compressed JSON file using pre-trained dictionary"""
        with open(file_path, 'rb') as f:
            decompressor = zstd.ZstdDecompressor(dict_data=self.zstd_dict)
            json_bytes = decompressor.stream_reader(f).read()

        return json.loads(json_bytes.decode('utf-8'))

    def collect_and_store(self):
        """Collect a single snapshot and store it"""
        try:
            # Get current timestamp
            now = datetime.now(timezone.utc)

            # Fetch data from API
            self.logger.info("Fetching bazaar data...")
            raw_data = self.client.get_bazaar_raw()

            if raw_data.get("lastUpdated") < self.previous_timestamp:
                print("content not updated... skipping")
                return True

            self.previous_timestamp = raw_data.get("lastUpdated")

            # Add collection metadata
            raw_data['_collection_timestamp'] = now.isoformat()

            # Get file path
            file_path = self._get_file_path(now)

            # Save compressed data
            original_size, compressed_size = self._save_compressed_json(raw_data, file_path)
            compression_ratio = compressed_size / original_size

            self.logger.info(
                f"Data saved: {file_path.name} "
                f"({original_size:,} -> {compressed_size:,} bytes, "
                f"{compression_ratio:.1%} of original)"
            )

            # Update index file
            self._update_index(now, file_path, original_size, compressed_size)

            return True

        except BazaarError as e:
            self.logger.error(f"Bazaar API error: {e}")
            return False
        except Exception as e:
            self.logger.error(f"Unexpected error during collection: {e}")
            return False

    def _update_index(self, timestamp: datetime, file_path: Path, original_size: int, compressed_size: int):
        """Update the index file with metadata about the collection"""
        index_path = self.data_dir / "index.json"

        # Load existing index or create new one
        if index_path.exists():
            with open(index_path, 'r') as f:
                index = json.load(f)
        else:
            index = {
                "created": datetime.now(timezone.utc).isoformat(),
                "files": [],
                "stats": {
                    "total_files": 0,
                    "total_original_size": 0,
                    "total_compressed_size": 0
                }
            }

        # Add new entry
        relative_path = file_path.relative_to(self.data_dir)
        index["files"].append({
            "timestamp": timestamp.isoformat(),
            "path": str(relative_path),
            "original_size": original_size,
            "compressed_size": compressed_size
        })

        # Update stats
        index["stats"]["total_files"] += 1
        index["stats"]["total_original_size"] += original_size
        index["stats"]["total_compressed_size"] += compressed_size
        index["stats"]["last_updated"] = timestamp.isoformat()

        # Keep only last 1000 entries in the index to prevent it from growing too large
        if len(index["files"]) > 1000:
            removed = index["files"][:-1000]
            index["files"] = index["files"][-1000:]

            # Adjust stats for removed entries
            for entry in removed:
                index["stats"]["total_original_size"] -= entry["original_size"]
                index["stats"]["total_compressed_size"] -= entry["compressed_size"]
                index["stats"]["total_files"] -= 1

        # Save index
        with open(index_path, 'w') as f:
            json.dump(index, f, indent=2)

    def get_stats(self) -> Dict[str, Any]:
        """Get collection statistics"""
        stats = {
            "months": {},
            "total_files": 0,
            "total_size_original": 0,
            "total_size_compressed": 0,
            "oldest_file": None,
            "newest_file": None
        }

        # Scan all month directories
        for month_dir in self.data_dir.iterdir():
            if month_dir.is_dir() and month_dir.name.count('_') == 1:
                try:
                    year, month = month_dir.name.split('_')
                    int(year), int(month)  # Validate format
                except ValueError:
                    continue  # Skip non-month directories

                files = list(month_dir.glob("*.json.zst"))
                month_stats = {
                    "file_count": len(files),
                    "total_size": sum(f.stat().st_size for f in files),
                    "first_file": None,
                    "last_file": None
                }

                if files:
                    # Sort by filename (which includes timestamp)
                    files.sort()
                    month_stats["first_file"] = files[0].name
                    month_stats["last_file"] = files[-1].name

                    # Update overall stats
                    stats["total_files"] += len(files)
                    stats["total_size_compressed"] += month_stats["total_size"]

                    if not stats["oldest_file"] or files[0].name < stats["oldest_file"]:
                        stats["oldest_file"] = files[0].name
                    if not stats["newest_file"] or files[-1].name > stats["newest_file"]:
                        stats["newest_file"] = files[-1].name

                stats["months"][month_dir.name] = month_stats

        return stats

    def load_month_data(self, year: int, month: int) -> List[Dict[str, Any]]:
        """Load all data for a specific month (utility for ML training)"""
        month_dir = self.data_dir / f"{year:04d}_{month:02d}"
        if not month_dir.exists():
            return []

        data = []
        files = sorted(month_dir.glob("*.json.zst"))

        self.logger.info(f"Loading {len(files)} files from {month_dir.name}")

        for file_path in files:
            try:
                snapshot = self._load_compressed_json(file_path)
                data.append(snapshot)
            except Exception as e:
                self.logger.warning(f"Failed to load {file_path.name}: {e}")

        return data

    def load_date_range(self, start_date: datetime, end_date: datetime) -> List[Dict[str, Any]]:
        """Load all data within a date range (utility for ML training)"""
        data = []

        # Find all relevant files
        for month_dir in self.data_dir.iterdir():
            if not month_dir.is_dir() or month_dir.name.count('_') != 1:
                continue

            for file_path in month_dir.glob("*.json.zst"):
                # Parse timestamp from filename
                try:
                    timestamp_str = file_path.stem.replace('.json', '')  # Remove .json from stem
                    timestamp = datetime.strptime(timestamp_str, "%Y%m%d_%H%M%S").replace(tzinfo=timezone.utc)

                    if start_date <= timestamp <= end_date:
                        snapshot = self._load_compressed_json(file_path)
                        data.append(snapshot)

                except Exception as e:
                    self.logger.warning(f"Failed to process {file_path.name}: {e}")

        # Sort by collection timestamp
        data.sort(key=lambda x: x.get('_collection_timestamp', ''))
        return data

    def run(self):
        """Main collection loop"""
        self.logger.info("Starting Bazaar data collector...")
        self.logger.info(f"Collection interval: {self.collection_interval} seconds")
        self.logger.info(f"Data directory: {self.data_dir}")

        # Print initial stats
        stats = self.get_stats()
        if stats["total_files"] > 0:
            self.logger.info(
                f"Found {stats['total_files']:,} existing files across {len(stats['months'])} months "
                f"({stats['total_size_compressed'] / 1024 / 1024:.1f} MB total)"
            )

        consecutive_failures = 0
        max_consecutive_failures = 5

        while self.running:
            success = self.collect_and_store()

            if success:
                consecutive_failures = 0
            else:
                consecutive_failures += 1
                if consecutive_failures >= max_consecutive_failures:
                    self.logger.error(
                        f"Too many consecutive failures ({consecutive_failures}), "
                        f"waiting longer before retry..."
                    )
                    time.sleep(self.collection_interval * 3)  # Wait 3x longer
                    consecutive_failures = 0  # Reset counter

            # Wait for next collection (if still running)
            if self.running:
                time.sleep(self.collection_interval)

        self.logger.info("Collector stopped gracefully")


def main():
    import argparse

    parser = argparse.ArgumentParser(description='Hypixel Bazaar Data Collector')
    parser.add_argument('--api-key', help='Hypixel API key (or set HYPIXEL_API_KEY env var)')
    parser.add_argument('--data-dir', default='bazaar_data', help='Data storage directory')
    parser.add_argument('--interval', type=int, default=900, help='Collection interval in seconds')
    parser.add_argument('--compression-level', type=int, default=22, help='ZSTD compression level (1-22)')
    parser.add_argument('--stats', action='store_true', help='Show collection statistics and exit')
    parser.add_argument('--load-month', nargs=2, type=int, metavar=('YEAR', 'MONTH'),
                        help='Load and display data for specific month (e.g., --load-month 2024 1)')

    args = parser.parse_args()

    # Get API key from args or environment
    api_key = args.api_key or os.getenv('HYPIXEL_API_KEY')

    # Create collector
    collector = BazaarCollector(
        api_key=api_key,
        data_dir=args.data_dir,
        collection_interval=args.interval,
        compression_level=args.compression_level
    )

    if args.stats:
        # Show stats and exit
        stats = collector.get_stats()
        if stats["total_files"] == 0:
            print("No data files found")
            return

        print("\nCollection Statistics:")
        print("=" * 50)
        print(f"Total files: {stats['total_files']:,}")
        print(
            f"Total compressed size: {stats['total_size_compressed']:,} bytes ({stats['total_size_compressed'] / 1024 / 1024:.1f} MB)")
        print(f"Date range: {stats['oldest_file']} to {stats['newest_file']}")
        print(f"Months collected: {len(stats['months'])}")

        print("\nBy Month:")
        for month, month_stats in sorted(stats["months"].items()):
            print(f"  {month}: {month_stats['file_count']:,} files, "
                  f"{month_stats['total_size'] / 1024 / 1024:.1f} MB")
            if month_stats['first_file']:
                print(f"    Range: {month_stats['first_file']} to {month_stats['last_file']}")

    elif args.load_month:
        # Load and show sample data for a month
        year, month = args.load_month
        data = collector.load_month_data(year, month)

        if not data:
            print(f"No data found for {year}-{month:02d}")
            return

        print(f"\nLoaded {len(data)} snapshots for {year}-{month:02d}")
        print("Sample data structure:")

        # Show structure of first snapshot
        first_snapshot = data[0]
        print(json.dumps({
            k: f"<{type(v).__name__}>" if k != "products" else f"<dict with {len(v)} products>"
            for k, v in first_snapshot.items()
        }, indent=2))

        # Show some product examples
        if "products" in first_snapshot:
            products = list(first_snapshot["products"].keys())[:5]
            print(f"\nSample products: {products}")

    else:
        # Run the collector
        collector.run()


if __name__ == "__main__":
    main()