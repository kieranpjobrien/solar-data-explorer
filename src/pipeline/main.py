"""Pipeline orchestrator — bronze → silver → gold.

Run with: uv run pipeline
      or: uv run python -m pipeline
"""

import time

from pipeline import bronze, silver, gold


def run() -> None:
    """Execute full ETL pipeline with timing."""
    print("=" * 60)
    print("Solar Data Explorer — TMY3 ETL Pipeline")
    print("=" * 60)

    overall_start = time.perf_counter()

    # Bronze: raw data ingestion
    print("\n[1/3] Bronze — raw data ingestion")
    t0 = time.perf_counter()
    bronze.run()
    print(f"  bronze: done in {time.perf_counter() - t0:.1f}s")

    # Silver: clean, enrich, market tagging
    print("\n[2/3] Silver — clean, enrich, tag")
    t0 = time.perf_counter()
    silver.run()
    print(f"  silver: done in {time.perf_counter() - t0:.1f}s")

    # Gold: weekly aggregation → JSON
    print("\n[3/3] Gold — weekly aggregation")
    t0 = time.perf_counter()
    gold.run()
    print(f"  gold: done in {time.perf_counter() - t0:.1f}s")

    total = time.perf_counter() - overall_start
    print(f"\n{'=' * 60}")
    print(f"Pipeline complete in {total:.1f}s")
    print(f"Output: data/gold/weekly_solar.json")
    print(f"{'=' * 60}")
