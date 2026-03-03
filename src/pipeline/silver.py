"""Silver layer — clean and enrich TMY3 data.

Reads raw CSVs from bronze, produces enriched Parquet:
- solar_enriched.parquet — hourly data with station metadata

Key data challenges handled:
- TMY3 uses "24:00" for midnight (invalid in standard time parsing)
- Column names vary across TMY3 versions — uses fallback mapping
- Date/time stored as separate string columns that need combining
"""

from pathlib import Path

import polars as pl

BRONZE_DIR = Path("data/bronze")
SILVER_DIR = Path("data/silver")

# TMY3 column name variations — map possible names to canonical names.
# The dataset may use slightly different headers depending on version.
COLUMN_MAP = {
    # Date and time
    "Date (MM/DD/YYYY)": "date_str",
    "Time (HH:MM)": "time_str",
    # Solar irradiance
    "GHI (W/m^2)": "ghi",
    "DNI (W/m^2)": "dni",
    # Station identifier — actual column name in the Kaggle TMY3 dataset
    "station_number": "station_id",
    # Alternate names (other TMY3 versions)
    "Station": "station_id",
    "USAF": "station_id",
    "GHI": "ghi",
    "DNI": "dni",
}

# Station metadata columns
META_COLUMN_MAP = {
    "USAF": "station_id",
    "Station Name": "site_name",
    "State": "state",
    "Latitude": "lat",
    "Longitude": "lon",
    "Site Name": "site_name",
}


def _discover_columns(header: list[str], col_map: dict[str, str]) -> dict[str, str]:
    """Match actual CSV headers to canonical names using the fallback map."""
    rename = {}
    for actual in header:
        actual_stripped = actual.strip()
        if actual_stripped in col_map:
            rename[actual] = col_map[actual_stripped]
    return rename


def _read_weather_data(bronze_dir: Path) -> pl.LazyFrame:
    """Read tmy3.csv with column discovery and datetime construction."""
    csv_path = bronze_dir / "tmy3.csv"

    # Read header to discover columns
    header_df = pl.read_csv(csv_path, n_rows=0)
    all_columns = header_df.columns
    rename_map = _discover_columns(all_columns, COLUMN_MAP)

    # Determine which raw columns we need
    needed_canonical = {"date_str", "time_str", "ghi", "dni", "station_id"}
    raw_cols_to_read = [raw for raw, canon in rename_map.items() if canon in needed_canonical]

    if not raw_cols_to_read:
        raise ValueError(
            f"Could not find required columns in {csv_path}. "
            f"Found: {all_columns}. Expected mappings for: {needed_canonical}"
        )

    selected_names = [rename_map[c] for c in raw_cols_to_read]
    print(f"  silver: reading weather data ({len(all_columns)} columns, selecting {len(raw_cols_to_read)}: {', '.join(selected_names)})")

    # Lazy scan for memory efficiency on the ~1.77GB file.
    # Only override schema for the columns we actually select — Polars validates
    # overrides against the full CSV header.
    lf = pl.scan_csv(csv_path)
    lf = lf.select(raw_cols_to_read)
    # Cast all selected columns to string before renaming (safe for parsing)
    lf = lf.with_columns([pl.col(c).cast(pl.Utf8) for c in raw_cols_to_read])
    lf = lf.rename(rename_map)

    # Handle TMY3 "24:00" midnight edge case:
    # "24:00" means midnight of the *next* day. Replace with "00:00"
    # and we'll add 1 day after parsing.
    lf = lf.with_columns(
        pl.col("time_str").str.replace("24:00", "00:00").alias("time_clean"),
        (pl.col("time_str") == "24:00").alias("is_midnight_24"),
    )

    # Construct datetime from date + time strings
    lf = lf.with_columns(
        pl.concat_str([pl.col("date_str"), pl.lit(" "), pl.col("time_clean")])
        .str.to_datetime("%m/%d/%Y %H:%M", strict=False)
        .alias("timestamp")
    )

    # Shift midnight-24 rows forward by 1 day
    lf = lf.with_columns(
        pl.when(pl.col("is_midnight_24"))
        .then(pl.col("timestamp") + pl.duration(days=1))
        .otherwise(pl.col("timestamp"))
        .alias("timestamp")
    )

    # Cast irradiance columns to float and station_id to string
    lf = lf.with_columns(
        pl.col("ghi").cast(pl.Float64),
        pl.col("dni").cast(pl.Float64),
        pl.col("station_id").cast(pl.Utf8),
    )

    return lf.select(["station_id", "timestamp", "ghi", "dni"])


def _read_station_metadata(bronze_dir: Path) -> pl.LazyFrame:
    """Read station metadata CSV and normalize columns."""
    meta_path = bronze_dir / "TMY3_StationsMeta.csv"
    header_df = pl.read_csv(meta_path, n_rows=0)
    rename_map = _discover_columns(header_df.columns, META_COLUMN_MAP)

    lf = pl.scan_csv(meta_path)
    lf = lf.rename(rename_map)

    # Ensure station_id is string for join
    lf = lf.with_columns(pl.col("station_id").cast(pl.Utf8))

    # Select only what we need
    available = set(lf.collect_schema().names())
    select_cols = [c for c in ["station_id", "site_name", "state", "lat", "lon"] if c in available]
    return lf.select(select_cols)


def run() -> Path:
    """Execute silver layer: clean and enrich. Returns silver dir."""
    SILVER_DIR.mkdir(parents=True, exist_ok=True)

    # Step 1: Read and join
    print("  silver: reading weather data...")
    weather_lf = _read_weather_data(BRONZE_DIR)

    print("  silver: reading station metadata...")
    meta_lf = _read_station_metadata(BRONZE_DIR)

    print("  silver: joining weather + metadata...")
    enriched_lf = weather_lf.join(meta_lf, on="station_id", how="left")

    # Collect to DataFrame for writing
    print("  silver: collecting enriched data...")
    enriched_df = enriched_lf.collect()

    n_stations = enriched_df["station_id"].n_unique()
    n_rows = len(enriched_df)
    print(f"  silver: {n_rows:,} hourly rows across {n_stations} stations")

    # Write hourly enriched data
    hourly_path = SILVER_DIR / "solar_enriched.parquet"
    enriched_df.write_parquet(hourly_path)
    print(f"  silver: wrote {hourly_path} ({hourly_path.stat().st_size / 1e6:.1f} MB)")

    return SILVER_DIR
