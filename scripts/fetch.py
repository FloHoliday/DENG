"""Step 3, fetch: download the raw OpenF1 data of one race weekend as JSON files into <LAKE_URI>/raw."""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from upath import UPath

from deng_f1 import fetch
from deng_f1.spark import lake

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--meeting-key",
        type=int,
        required=True,
        help="OpenF1 meeting_key of the race weekend, as found by check_source.py",
    )
    parser.add_argument(
        "--raw-dir",
        type=UPath,
        default=lake("raw"),
        help="local path or gs://bucket/path, default: <LAKE_URI>/raw (written straight to GCS when LAKE_URI is gs://)",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="download already fetched sessions again and replace only files that changed at the source (SHA-256)",
    )
    args = parser.parse_args()

    failed = fetch.run(args.meeting_key, args.raw_dir, args.refresh)
    # Fail fast: nothing is loaded until every session is complete; a re-run resumes.
    if failed:
        sys.exit(f"{failed} sessions failed, re-run to resume")
