# Pipeline Walkthrough

A step-by-step explanation of the Solar Data Explorer pipeline: what it does, why it's built this way, and what I'd do differently in production.

## The Task

Read hourly solar CSV data from 1,000+ US weather stations, compute weekly average GHI and DNI per station, output as JSON.

## Running It

```bash
uv run pipeline
```

One command. `uv` handles the virtual environment, dependency installation, and script execution. The pipeline takes ~3.5 seconds once the source data is on local.

## Architecture: Bronze, Silver, Gold

The pipeline uses a medallion architecture — a layered pattern where each stage has one job:

- **Bronze** — raw data exactly as received from Kaggle
- **Silver** — cleaned, validated, and enriched
- **Gold** — aggregated to the output spec

This separation means I can change how I aggregate (gold) without re-downloading or re-cleaning. Each layer can be run independently.

## Step by Step

### 1. Bronze (`src/pipeline/bronze.py`)

Downloads two files from Kaggle via their API:
- `tmy3.csv` — 1.77 GB of hourly weather observations (~8.9M rows)
- `TMY3_StationsMeta.csv` — station metadata (name, coordinates, state)

The download is **idempotent**: it checks whether the files already exist before hitting Kaggle. 

### 2. Silver (`src/pipeline/silver.py`)

This is where data is processed/cleaned. The raw CSV has **69 columns**, we need 7. Date, time, GHI, DNI, station ID, plus ETR and ETRN (extraterrestrial radiation) for validation. Everything else (wind, temperature, cloud cover, quality flags, etc.) isn't needed for this task. ETR and ETRN are dropped after validation.

**Timestamp construction:** Date and time are stored as separate string columns in the CSV (`"01/01/1998"` and `"01:00"`). We concatenate and parse into proper datetimes.

**The 24:00 midnight edge case:** TMY3 uses hour-ending timestamps. `01:00` means "data from 00:00 to 01:00." The last hour of the year is stamped `24:00` — which is not valid in standard datetime parsing. The fix: replace `24:00` with `00:00`, then add one day to those rows. This is documented in the TMY3 manual (NREL/TP-581-43156, Table 1-3).

**Metadata join:** Station metadata (site name, latitude, longitude, state) is joined via a left join on station ID. All 1,020 stations have matching metadata.

**Data validation and clamping:** Before writing, the pipeline validates every hourly reading at two levels:

1. **Per-hour validation against ETR/ETRN.** The CSV includes extraterrestrial radiation columns — the theoretical maximum solar energy for each specific hour, calculated from solar geometry. If GHI exceeds ETR, or DNI exceeds ETRN, more energy is reaching the ground than arrives at the top of the atmosphere. An impossible outcome. The model producing the irradiance value got it wrong. The pipeline reads ETR/ETRN, clamps any violations, and drops the columns after validation.

2. **Absolute limits.** GHI capped at 1,200 W/m² (clear-sky ground maximum), DNI capped at 1,361 W/m² (solar constant). These catch any remaining violations that the per-hour check misses — for example, nighttime hours where ETR is zero and the per-hour check doesn't apply.

In this dataset: 12,510 GHI readings exceed ETR across 292 stations (worst excess: 552 W/m²), 317 DNI readings exceed ETRN across 17 stations, and 2 DNI readings exceed the solar constant outright. All are modelling errors in the TMY3 source data — nearly all TMY3 values are modelled from cloud cover estimates, not direct measurements. The pipeline clamps and logs every violation. There are also 6 null irradiance values out of 8.9M rows — these are left as-is and skipped during aggregation.

**Output:** `data/silver/solar_enriched.parquet` — Parquet preserves data types so downstream steps don't re-parse 8.9 million timestamps.

### 3. Gold (`src/pipeline/gold.py`)

Reads the silver Parquet, groups by station and ISO 8601 week, computes mean GHI and DNI, and writes JSON matching the exercise spec.

**Smoke test:** After writing, the pipeline validates all 1,020 stations:
- No null coordinates
- GHI and DNI weekly averages within physically reasonable bounds (50–1,200 W/m²)

All stations pass.

## Technology Choices

**polars over pandas:** I prefer polars for its lazy evaluation model. For a 1.77 GB file, lazy scanning means I describe what columns and transformations I want, and polars optimises the execution plan. Pandas would also work — I'd use chunked reading. This is partly a preference choice.

**uv over pip/poetry:** `uv` is a modern Python package manager that handles virtual environments, dependency resolution, and script execution in one tool. The `uv.lock` lockfile ensures deterministic builds — anyone who clones gets exactly the same versions. One command to run: `uv run pipeline`.

**Parquet for the intermediate layer:** Columnar format that preserves types and is ~10x smaller than CSV. Means gold doesn't re-parse timestamps from strings on every run.

**Medallion pattern:** General data engineering best practice for layered pipelines. Each layer has one responsibility and can be re-run independently.

## Data Quality Notes

- **TMY3 is modelled data.** Less than 1% of stations had pyranometers (instruments that directly measure solar irradiance). The rest are modelled from cloud cover observations. This is a characteristic of the dataset, not a flaw in the pipeline.
- **TMY is not a time series.** Each month is selected from a different year to represent "typical" conditions. You can't do year-over-year trend analysis with TMY data. 
- **12,510 hourly GHI readings exceed their per-hour theoretical maximum** (ETR), across 292 stations. 317 DNI readings exceed ETRN. 2 DNI readings exceed the solar constant outright. All clamped to physical limits.
- **6 null irradiance readings** out of 8.9M (negligible). Polars `mean()` skips nulls — a week with 150 valid hours and 18 null hours computes the mean from the 150.

## Beyond the Brief

As a stretch goal, the pipeline also tags each station with its US electricity market region (ISO/RTO) and produces a market-resolution summary. This is documented separately in [design_notes.md](design_notes.md).

## What I'd Do Differently in Production

- **Use actual weather years** instead of TMY. TMY gives "typical" conditions but can't assess variability or extreme events. NSRDB satellite data provides real temporal resolution across multiple years, enabling P50/P90 energy yield estimates.
- **County-level ISO mapping** instead of state-level. Some states span multiple ISOs.
- **Partitioned output** instead of a single JSON file. At scale, you'd partition by region or time period.
- **Stricter validation** — schema enforcement, cross-station consistency checks, automated tests.
