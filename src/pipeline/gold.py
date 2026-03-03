"""Gold layer — weekly aggregation and JSON output.

Reads the hourly enriched Parquet from silver, computes weekly average
GHI and DNI per station, and outputs JSON matching the exercise spec.

Also produces a market-resolution summary with ISO/RTO context as a
separate deliverable demonstrating energy domain knowledge.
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


def _build_market_summary_json(market_df: pl.DataFrame) -> list[dict]:
    """Build JSON with market context — separate deliverable."""
    weekly = (
        market_df
        .with_columns(pl.col("timestamp").dt.truncate("1w").alias("week"))
        .group_by([
            "station_id", "site_name", "lon", "lat",
            "iso_region", "settlement_interval_min", "week",
        ])
        .agg(
            pl.col("ghi").mean().round(2).alias("ghi"),
            pl.col("dni").mean().round(2).alias("dni"),
        )
        .sort(["station_id", "week"])
    )

    stations = []
    for (station_id, site_name, lon, lat, iso_region, interval), group in weekly.group_by(
        ["station_id", "site_name", "lon", "lat", "iso_region", "settlement_interval_min"],
        maintain_order=True,
    ):
        data_rows = []
        for row in group.iter_rows(named=True):
            ts = row["week"]
            timestamp_ms = int(ts.timestamp() * 1000) if hasattr(ts, "timestamp") else int(ts)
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
            "iso_region": str(iso_region) if iso_region else "NONE",
            "settlement_interval_min": int(interval) if interval else 60,
            "data": data_rows,
        })

    return stations


def run() -> Path:
    """Execute gold layer: weekly aggregation → JSON. Returns gold dir."""
    GOLD_DIR.mkdir(parents=True, exist_ok=True)

    # --- Exercise spec output: weekly averages from hourly data ---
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

    # --- Market resolution summary (domain bonus) ---
    market_path = SILVER_DIR / "solar_market_resolution.parquet"
    if market_path.exists():
        print(f"  gold: reading {market_path} for market summary...")
        market_df = pl.read_parquet(market_path)
        market_json = _build_market_summary_json(market_df)

        market_output = GOLD_DIR / "market_resolution_summary.json"
        with open(market_output, "w") as f:
            json.dump(market_json, f, indent=2)
        print(f"  gold: wrote {market_output} — {len(market_json)} stations with ISO tags")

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

    # Validate every station
    warnings = []
    for s in stations:
        sid = s["id"]

        if None in s["coordinates"]:
            warnings.append(f"  {sid}: null coordinates")

        if not s["data"]:
            warnings.append(f"  {sid}: no data rows")
            continue

        ghis = [d["ghi"] for d in s["data"] if d["ghi"] is not None]
        dnis = [d["dni"] for d in s["data"] if d["dni"] is not None]

        if ghis:
            max_ghi = max(ghis)
            if max_ghi > 1200:
                warnings.append(f"  {sid}: max GHI {max_ghi:.1f} exceeds physical limit (~1200 W/m²)")
            elif max_ghi < 50:
                warnings.append(f"  {sid}: max GHI {max_ghi:.1f} seems unusually low")

        if dnis:
            max_dni = max(dnis)
            if max_dni > 1200:
                warnings.append(f"  {sid}: max DNI {max_dni:.1f} exceeds physical limit (~1200 W/m²)")
            elif max_dni < 50:
                warnings.append(f"  {sid}: max DNI {max_dni:.1f} seems unusually low")

    if warnings:
        print(f"  {len(warnings)} warnings:")
        for w in warnings:
            print(w)
    else:
        print(f"  all {len(stations)} stations passed — valid coordinates, GHI/DNI in range")
