"""Gold layer — weekly aggregation and JSON output.

Reads the hourly enriched Parquet from silver, computes weekly average
GHI and DNI per station, and outputs JSON matching the exercise spec.
"""

import json
from pathlib import Path

import polars as pl

SILVER_DIR = Path("data/silver")
GOLD_DIR = Path("data/gold")


def _weekly_aggregate(df: pl.DataFrame) -> pl.DataFrame:
    """Group by station + ISO week, compute mean GHI and DNI."""
    return (
        df
        .with_columns(pl.col("timestamp").dt.truncate("1w").alias("week"))
        .group_by(["station_id", "site_name", "lon", "lat", "week"])
        .agg(
            pl.col("ghi").mean().round(2).alias("ghi"),
            pl.col("dni").mean().round(2).alias("dni"),
        )
        .sort(["station_id", "week"])
    )


def _build_station_json(weekly_df: pl.DataFrame) -> list[dict]:
    """Build the JSON structure matching the exercise spec."""
    stations = []

    for (station_id, site_name, lon, lat), group in weekly_df.group_by(
        ["station_id", "site_name", "lon", "lat"], maintain_order=True
    ):
        data_rows = []
        for row in group.iter_rows(named=True):
            ts = row["week"]
            # Convert to milliseconds since epoch
            if hasattr(ts, "timestamp"):
                timestamp_ms = int(ts.timestamp() * 1000)
            else:
                timestamp_ms = int(ts)

            data_rows.append({
                "timestamp": timestamp_ms,
                "ghi": row["ghi"],
                "dni": row["dni"],
            })

        stations.append({
            "id": str(station_id),
            "site_name": str(site_name) if site_name else "",
            "coordinates": [
                round(float(lon), 4) if lon is not None else None,
                round(float(lat), 4) if lat is not None else None,
            ],
            "data": data_rows,
        })

    return stations


def run() -> Path:
    """Execute gold layer: weekly aggregation → JSON. Returns gold dir."""
    GOLD_DIR.mkdir(parents=True, exist_ok=True)

    hourly_path = SILVER_DIR / "solar_enriched.parquet"
    print(f"  gold: reading {hourly_path}...")
    hourly_df = pl.read_parquet(hourly_path)

    print("  gold: computing weekly averages...")
    weekly_df = _weekly_aggregate(hourly_df)

    station_json = _build_station_json(weekly_df)

    output_path = GOLD_DIR / "weekly_solar.json"
    with open(output_path, "w") as f:
        json.dump(station_json, f, indent=2)

    n_stations = len(station_json)
    avg_weeks = sum(len(s["data"]) for s in station_json) / max(n_stations, 1)
    print(f"  gold: wrote {output_path} — {n_stations} stations, ~{avg_weeks:.0f} weeks each")

    # Smoke test
    _smoke_test(station_json)

    return GOLD_DIR


def _smoke_test(stations: list[dict]) -> None:
    """Quick sanity checks on output data."""
    print("\n  === Smoke Test ===")
    print(f"  stations: {len(stations)}")

    if not stations:
        print("  WARNING: no stations in output!")
        return

    # Check a sample station
    sample = stations[len(stations) // 2]
    print(f"  sample station: {sample['id']} — {sample['site_name']}")
    print(f"  coordinates: {sample['coordinates']}")
    print(f"  weeks: {len(sample['data'])}")

    if sample["data"]:
        ghis = [d["ghi"] for d in sample["data"] if d["ghi"] is not None]
        dnis = [d["dni"] for d in sample["data"] if d["dni"] is not None]
        if ghis:
            print(f"  GHI range: {min(ghis):.1f} – {max(ghis):.1f} W/m²")
        if dnis:
            print(f"  DNI range: {min(dnis):.1f} – {max(dnis):.1f} W/m²")

        # Physical reasonableness check
        max_ghi = max(ghis) if ghis else 0
        if max_ghi > 1200:
            print(f"  WARNING: max GHI {max_ghi} exceeds physical limit (~1200 W/m²)")
        elif max_ghi < 50:
            print(f"  WARNING: max GHI {max_ghi} seems unusually low")
        else:
            print("  GHI values look physically reasonable")
