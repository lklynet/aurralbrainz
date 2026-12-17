#!/usr/bin/env python3
import argparse
import os
import sys
import urllib.error
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "aurral_data"))

from world_curator import call_llm, curate_evidence, validate_world_entry  # noqa: F401
from worlds import CATALOG_PATH


def main() -> None:
    default_work = Path(os.environ.get("WORK", ROOT / "aurral_data" / "work"))
    parser = argparse.ArgumentParser(description="Name discovered graph worlds offline.")
    parser.add_argument("--evidence", type=Path, default=default_work / "worlds_evidence.jsonl")
    parser.add_argument("--catalog", type=Path, default=CATALOG_PATH)
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    url = os.environ.get("EDITORIAL_LLM_URL", "").strip()
    api_key = os.environ.get("EDITORIAL_LLM_API_KEY", "").strip()
    model = os.environ.get("EDITORIAL_LLM_MODEL", "").strip()
    if not (url and api_key and model):
        sys.exit("Set EDITORIAL_LLM_URL, EDITORIAL_LLM_API_KEY, and EDITORIAL_LLM_MODEL")

    try:
        accepted, rejected = curate_evidence(
            args.evidence,
            args.catalog,
            url=url,
            api_key=api_key,
            model=model,
            batch_size=args.batch_size,
            limit=args.limit,
            dry_run=args.dry_run,
        )
    except urllib.error.URLError as exc:
        sys.exit(f"LLM request failed: {exc}")
    print(f"curated worlds: {accepted} accepted, {rejected} rejected")


if __name__ == "__main__":
    main()
