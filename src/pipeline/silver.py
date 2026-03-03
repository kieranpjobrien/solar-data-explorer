"""Silver layer — clean, enrich, and tag TMY3 data with market context.

Reads raw CSVs from bronze, produces two Parquet files:
1. solar_enriched.parquet — hourly data with station metadata + ISO region tags
2. solar_market_resolution.parquet — interpolated to settlement-interval resolution

Key data challenges handled:
- TMY3 uses "24:00" for midnight (invalid in standard time parsing)
- Column names vary across TMY3 versions — uses fallback mapping
- Date/time stored as separate string columns that need combining
"""

from pathlib import Path

import polars as pl

from pipeline.market_intervals import (
    ISO_SETTLEMENT_MINUTES,
    STATE_TO_ISO,
    get_settlement_minutes,
)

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
    # Extraterrestrial radiation — used for per-hour validation, then dropped
    "ETR (W/m^2)": "etr",
    "ETRN (W/m^2)": "etrn",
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
    needed_canonical = {"date_str", "time_str", "ghi", "dni", "etr", "etrn", "station_id"}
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
        pl.col("etr").cast(pl.Float64),
        pl.col("etrn").cast(pl.Float64),
        pl.col("station_id").cast(pl.Utf8),
    )

    return lf.select(["station_id", "timestamp", "ghi", "dni", "etr", "etrn"])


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


def _tag_iso_regions(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Add iso_region and settlement_interval_min columns based on state."""
    # Build mapping expressions
    state_iso_expr = pl.col("state").replace_strict(
        STATE_TO_ISO, default="NONE"
    ).alias("iso_region")

    lf = lf.with_columns(state_iso_expr)

    lf = lf.with_columns(
        pl.col("iso_region")
        .replace_strict(
            {k: str(v) for k, v in ISO_SETTLEMENT_MINUTES.items()},
            default="60",
        )
        .cast(pl.Int32)
        .alias("settlement_interval_min")
    )

    return lf


def _interpolate_sample_stations(df: pl.DataFrame, output_path: Path) -> None:
    """Interpolate a sample of stations to market settlement intervals.

    Picks one representative station per ISO region to demonstrate the
    capability without producing a ~100M row dataset. In production,
    you'd run this as a batch job or stream to partitioned Parquet.
    """
    canonical_cols = df.columns
    results = []

    # Pick one station per ISO region (the first alphabetically)
    sample_stations = (
        df.select(["station_id", "iso_region", "settlement_interval_min"])
        .unique(subset=["station_id"])
        .sort("station_id")
        .group_by("iso_region")
        .first()
    )

    station_ids = sample_stations["station_id"].to_list()
    print(f"  silver: interpolating {len(station_ids)} sample stations (one per ISO region)...")

    for sid in station_ids:
        group = df.filter(pl.col("station_id") == sid).sort("timestamp")
        interval_min = group["settlement_interval_min"][0]

        if interval_min >= 60:
            results.append(group.select(canonical_cols))
            continue

        upsampled = (
            group
            .upsample("timestamp", every=f"{interval_min}m")
            .with_columns(
                pl.col("ghi").interpolate(),
                pl.col("dni").interpolate(),
            )
            .with_columns(
                pl.col("station_id").forward_fill(),
                pl.col("site_name").forward_fill(),
                pl.col("state").forward_fill(),
                pl.col("lat").forward_fill(),
                pl.col("lon").forward_fill(),
                pl.col("iso_region").forward_fill(),
                pl.col("settlement_interval_min").forward_fill(),
            )
            .select(canonical_cols)
        )
        results.append(upsampled)

    result = pl.concat(results)
    result.write_parquet(output_path)
    print(f"  silver: sample has {len(result):,} rows across {len(station_ids)} stations")


def _validate_and_clamp(df: pl.DataFrame) -> pl.DataFrame:
    """Validate hourly irradiance and clamp physically impossible values.

    Two levels of validation:
    1. Per-hour: GHI must not exceed ETR (extraterrestrial horizontal radiation)
       and DNI must not exceed ETRN (extraterrestrial normal radiation) for that
       hour. These are the theoretical maxima based on solar geometry — more
       energy can't reach the ground than arrives at the top of the atmosphere.
    2. Absolute: GHI capped at 1200 W/m² (clear-sky ground max), DNI capped
       at 1361 W/m² (solar constant).

    Values that fail are clamped and logged. ETR/ETRN columns are dropped
    after validation — they're not needed downstream.
    """
    GHI_ABS_LIMIT = 1200  # clear-sky maximum at ground level
    DNI_ABS_LIMIT = 1361  # solar constant (top of atmosphere)

    print("  silver: validating hourly irradiance values...")

    # --- Per-hour validation against extraterrestrial radiation ---
    # Only check rows where ETR/ETRN > 0 (daytime hours)
    ghi_over_etr = df.filter((pl.col("etr") > 0) & (pl.col("ghi") > pl.col("etr")))
    dni_over_etrn = df.filter((pl.col("etrn") > 0) & (pl.col("dni") > pl.col("etrn")))

    if len(ghi_over_etr) > 0:
        n_stations = ghi_over_etr["station_id"].n_unique()
        max_excess = (ghi_over_etr["ghi"] - ghi_over_etr["etr"]).max()
        print(f"  silver: {len(ghi_over_etr):,} GHI readings exceed ETR "
              f"(across {n_stations} stations, worst excess: {max_excess:.0f} W/m²)")
    if len(dni_over_etrn) > 0:
        n_stations = dni_over_etrn["station_id"].n_unique()
        max_excess = (dni_over_etrn["dni"] - dni_over_etrn["etrn"]).max()
        print(f"  silver: {len(dni_over_etrn):,} DNI readings exceed ETRN "
              f"(across {n_stations} stations, worst excess: {max_excess:.0f} W/m²)")

    # Clamp GHI to ETR and DNI to ETRN where ETR/ETRN > 0
    df = df.with_columns(
        pl.when(pl.col("etr") > 0)
        .then(pl.min_horizontal("ghi", "etr"))
        .otherwise(pl.col("ghi"))
        .alias("ghi"),
        pl.when(pl.col("etrn") > 0)
        .then(pl.min_horizontal("dni", "etrn"))
        .otherwise(pl.col("dni"))
        .alias("dni"),
    )

    # --- Absolute limits (catches nighttime hours where ETR is zero) ---
    bad_ghi_abs = df.filter(pl.col("ghi") > GHI_ABS_LIMIT)
    bad_dni_abs = df.filter(pl.col("dni") > DNI_ABS_LIMIT)
    if len(bad_ghi_abs) > 0 or len(bad_dni_abs) > 0:
        print(f"  silver: also clamping {len(bad_ghi_abs)} GHI and {len(bad_dni_abs)} DNI "
              f"readings above absolute limits ({GHI_ABS_LIMIT}/{DNI_ABS_LIMIT} W/m²)")
        df = df.with_columns(
            pl.col("ghi").clip(upper_bound=GHI_ABS_LIMIT),
            pl.col("dni").clip(upper_bound=DNI_ABS_LIMIT),
        )

    if len(ghi_over_etr) == 0 and len(dni_over_etrn) == 0:
        print("  silver: all hourly values within physical limits")

    # --- Null check ---
    null_ghi = df.filter(pl.col("ghi").is_null()).height
    null_dni = df.filter(pl.col("dni").is_null()).height
    total = len(df)
    if null_ghi > 0 or null_dni > 0:
        print(f"  silver: null values — GHI: {null_ghi}/{total} ({null_ghi/total*100:.2f}%), "
              f"DNI: {null_dni}/{total} ({null_dni/total*100:.2f}%)")
    else:
        print(f"  silver: no null irradiance values in {total:,} rows")

    # Drop ETR/ETRN — used for validation only, not needed downstream
    df = df.drop(["etr", "etrn"])

    return df


def run() -> Path:
    """Execute silver layer: clean, enrich, tag, interpolate. Returns silver dir."""
    SILVER_DIR.mkdir(parents=True, exist_ok=True)

    # Step 1: Read and join
    print("  silver: reading weather data...")
    weather_lf = _read_weather_data(BRONZE_DIR)

    print("  silver: reading station metadata...")
    meta_lf = _read_station_metadata(BRONZE_DIR)

    print("  silver: joining weather + metadata...")
    enriched_lf = weather_lf.join(meta_lf, on="station_id", how="left")

    # Step 2: Tag ISO regions
    print("  silver: tagging ISO/RTO regions...")
    enriched_lf = _tag_iso_regions(enriched_lf)

    # Collect to DataFrame for writing and interpolation
    print("  silver: collecting enriched data...")
    enriched_df = enriched_lf.collect()

    n_stations = enriched_df["station_id"].n_unique()
    n_rows = len(enriched_df)
    print(f"  silver: {n_rows:,} hourly rows across {n_stations} stations")

    # Step 2.5: Validate and clamp physically impossible values
    enriched_df = _validate_and_clamp(enriched_df)

    # Write hourly enriched data
    hourly_path = SILVER_DIR / "solar_enriched.parquet"
    enriched_df.write_parquet(hourly_path)
    print(f"  silver: wrote {hourly_path} ({hourly_path.stat().st_size / 1e6:.1f} MB)")

    # Step 3: Market-resolution interpolation (sample — one station per ISO)
    # Full interpolation would produce ~100M rows; sample demonstrates the approach.
    print("  silver: interpolating sample stations to market settlement intervals...")
    market_path = SILVER_DIR / "solar_market_resolution.parquet"
    _interpolate_sample_stations(enriched_df, market_path)
    print(f"  silver: wrote {market_path} ({market_path.stat().st_size / 1e6:.1f} MB)")

    return SILVER_DIR
