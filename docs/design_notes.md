# Design Notes

Technical decisions and domain reasoning behind the pipeline.

## Architecture: Medallion Pattern

The pipeline follows a bronze → silver → gold medallion architecture, a common data engineering pattern (popularised by Databricks). Each layer has a clear responsibility:

- **Bronze** — raw data exactly as received (Kaggle download)
- **Silver** — cleaned, validated, enriched with metadata
- **Gold** — aggregated to the output spec (weekly averages as JSON)

This separation means you can re-run gold without re-downloading or re-cleaning, and the silver layer is reusable for other analyses.

## TMY Limitations for Time Series Analysis

TMY data is explicitly **not** a time series. Each month is selected from a different year to be "typical" for that month. This means:

- No year-over-year trends (can't assess climate change impacts)
- No multi-year extremes (can't size for worst-case)
- December 31 → January 1 transition may have a discontinuity (different source years)

For the weekly aggregation in this exercise, these limitations are acceptable — we're computing averages per week-of-year, which is exactly what TMY is designed for.

## Data Validation: Using ETR/ETRN

The TMY3 CSV includes extraterrestrial radiation columns (ETR for horizontal, ETRN for normal-to-sun). These are the theoretical maximum solar energy for each hour, calculated analytically from solar geometry — not modelled or measured. They represent how much energy arrives at the top of the atmosphere.

The pipeline uses these as per-hour validation: if GHI exceeds ETR, or DNI exceeds ETRN, the irradiance value is physically impossible (more energy at ground level than at the top of the atmosphere). These are clamped and logged.

In this dataset:
- **12,510 GHI readings** exceed ETR across 292 stations (worst: 552 W/m² excess)
- **317 DNI readings** exceed ETRN across 17 stations
- **2 DNI readings** exceed the solar constant (1,361 W/m²) outright

All are modelling artefacts — expected in a dataset where nearly all values are modelled from cloud cover rather than directly measured.

An additional absolute limit caps GHI at 1,200 W/m² and DNI at 1,361 W/m² as a safety net for nighttime hours where ETR is zero.

ETR and ETRN are dropped after validation — they are not needed downstream.

## Cross-Column Consistency

Cloud cover and precipitable water columns are not used in the pipeline, but were checked for consistency with irradiance values:

- **78,821 rows** (0.9%) have high cloud cover (≥ 8/10), high moisture (> 3 cm precipitable water), but GHI > 500 W/m². Mostly explainable by breaks in cloud cover during the hour, but the volume suggests the cloud observations and irradiance models are not always consistent — they come from different data sources.
- **3 rows** have clear sky (≤ 1/10 cloud), summer noon, strong ETR, but GHI < 100 with DNI of zero. A modelling error at one station on one day.

These are not clamped because the irradiance values are not physically impossible — just inconsistent with the meteorological observations. Clamping would require choosing which data source to trust.

## Potential Extensions

If this were a production system, natural next steps would include:

- **Use actual weather years** instead of TMY, for variability and extreme event analysis
- **NSRDB integration** — swap TMY3 for satellite-derived data at 30-minute resolution
- **Capacity factor calculation** — convert GHI to expected generation for a given panel tilt/azimuth
- **Duck curve analysis** — overlay solar profiles with load shapes to identify net-load ramps

---

## Stretch Goals (Beyond the Brief)

The following were added beyond the exercise spec to demonstrate energy domain awareness.

### ISO/RTO Market Tagging

Each station is tagged with its US electricity market region based on state. This provides context for how the solar data would be used in practice — siting decisions, revenue estimation, and dispatch modelling all depend on which market a station sits in.

### State-to-ISO Mapping Simplifications

Several states span multiple ISO/RTO territories:

- **Texas**: mostly ERCOT, but the panhandle is SPP and parts of east Texas are MISO
- **Montana**: split between MISO (eastern) and WECC (western)
- **North Carolina**: mostly in Duke/Southern territory but partially PJM
- **Illinois/Indiana**: split between PJM and MISO

The pipeline assigns each state to its **primary** ISO based on where the majority of load/generation sits. A more precise mapping would use county-level or utility-territory-level data, but that's beyond the scope of this exercise.

### Market-Resolution Resampling

The exercise asks for weekly averages, but solar generation is dispatched and settled at much finer intervals in wholesale electricity markets:

| ISO/RTO | Settlement Interval | Coverage |
|-|-|-|
| CAISO | 5 min | California |
| ERCOT | 15 min | Texas (majority) |
| PJM | 5 min | Mid-Atlantic, Ohio Valley |
| MISO | 5 min | Midwest, South |
| SPP | 5 min | Great Plains |
| NYISO | 5 min | New York |
| ISO-NE | 5 min | New England |

Matching solar resource data to settlement intervals matters because:

1. **Revenue estimation** — solar plant revenue depends on real-time prices at 5- or 15-minute intervals, not hourly averages. An hourly average can mask the intra-hour variability that affects pricing.
2. **Dispatch modeling** — grid operators schedule generation at settlement resolution. Hourly data underestimates ramp rates.
3. **Storage co-optimization** — battery dispatch alongside solar needs sub-hourly profiles to capture arbitrage value.

The pipeline produces `solar_market_resolution.parquet` with one sample station per ISO interpolated to its local market interval. This is a separate deliverable from the exercise spec — full interpolation would produce ~100M rows.

### Why Linear Interpolation Is Acceptable Here

TMY3 data is already modeled (estimated from cloud cover), not raw measurements. The hourly values are themselves interpolations of sorts. Linear interpolation to 5- or 15-minute resolution is a standard approach for:

- Feasibility screening and resource assessment
- Long-term energy yield estimation
- Comparing relative solar resource across sites

For production dispatch modeling, you'd use satellite-derived sub-hourly data (e.g., NSRDB PSM at 30-minute resolution).
