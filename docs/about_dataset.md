# TMY3 Solar Dataset

## Overview

The TMY3 (Typical Meteorological Year, version 3) dataset contains hourly values of solar radiation and meteorological elements for a 1-year period across 1,000+ US weather stations. It was produced by the National Renewable Energy Laboratory (NREL).

**Source:** [Kaggle — US DOE TMY3 Solar](https://www.kaggle.com/datasets/us-doe/tmy3-solar)

## What is a TMY?

A Typical Meteorological Year is a composite dataset: 12 calendar months selected from different years of observed data, chosen to represent "typical" conditions for each month at each station. This means:

- The data represents **typical** conditions, not extreme events
- Each month may come from a **different year** (e.g., January from 2003, February from 1998)
- It is **not appropriate for time series analysis** — there are no year-over-year trends
- It **is** appropriate for estimating long-term solar resource availability

## Files

| File | Description |
|-|-|
| `tmy3.csv` | Hourly weather observations (~1.77 GB, ~8.7M rows) |
| `TMY3_StationsMeta.csv` | Station metadata (USAF ID, name, lat/lon, state) |
| `43156.pdf` | TMY3 user manual with full field descriptions |

## Key Fields Used

- **GHI** (Global Horizontal Irradiance, W/m²) — total solar radiation on a horizontal surface
- **DNI** (Direct Normal Irradiance, W/m²) — direct beam radiation perpendicular to the sun
- **DHI** (Diffuse Horizontal Irradiance, W/m²) — scattered sky radiation on a horizontal surface

## Important Notes

- Nearly all solar data is **modeled from cloud cover estimates**, not directly measured. Less than 1% of stations had pyranometers.
- TMY3 is **not the latest** solar dataset. NREL's NSRDB (National Solar Radiation Database) provides satellite-derived data with better spatial and temporal coverage. TMY3 remains widely used for quick feasibility assessments.
- The relationship GHI = DNI × cos(zenith) + DHI holds approximately for each hourly record.
