# Solar Data Explorer

ETL pipeline that processes [TMY3 solar weather data](https://www.kaggle.com/datasets/us-doe/tmy3-solar) (hourly observations from 1,000+ US stations) into weekly average irradiance per station, output as JSON.

## Quick Start

```bash
# Prerequisites: Python 3.11+, uv, Kaggle API credentials
# Set up Kaggle credentials (see .env.example)

uv run pipeline
```

That's it. One command downloads the data, cleans it, and produces the output.

## What It Does

The pipeline follows a **medallion architecture** (bronze → silver → gold):

1. **Bronze** — Downloads raw TMY3 data from Kaggle (~1.77 GB, 8.9M rows across 1,020 stations)
2. **Silver** — Constructs datetimes from separate date/time string columns, handles the TMY3 "24:00" midnight edge case, joins station metadata (name, coordinates, state), writes enriched Parquet
3. **Gold** — Computes weekly average GHI and DNI per station → `data/gold/weekly_solar.json`. Runs a smoke test across all 1,020 stations to validate output.

## Output Format

```json
[
  {
    "id": "723860",
    "site_name": "LAS VEGAS MCCARRAN INTL AP",
    "coordinates": [-115.1667, 36.0833],
    "data": [
      {"timestamp": 978307200000, "ghi": 142.35, "dni": 218.67},
      {"timestamp": 978912000000, "ghi": 156.12, "dni": 231.45}
    ]
  }
]
```

## Project Structure

```
src/pipeline/
├── main.py                # Orchestrator (bronze → silver → gold)
├── bronze.py              # Kaggle download, file staging
├── silver.py              # Clean, enrich, write Parquet
├── gold.py                # Weekly aggregation → JSON
└── market_intervals.py    # US state → ISO/RTO region mapping
```

## Beyond the Brief

The core deliverable is the weekly JSON. As a stretch goal, the pipeline also demonstrates energy market awareness:

- **ISO/RTO tagging** — each station is mapped to its electricity market region (CAISO, ERCOT, PJM, etc.) based on state
- **Settlement-interval resampling** — one sample station per ISO is interpolated to the market's real-time settlement interval (5 or 15 minutes)
- **Market resolution output** — `data/gold/market_resolution_sample.json` includes ISO region metadata

See [docs/design_notes.md](docs/design_notes.md) for detailed domain reasoning.

## Prerequisites

- Python 3.11+
- [uv](https://docs.astral.sh/uv/) (Python package manager)
- Kaggle API credentials ([instructions](https://www.kaggle.com/docs/api#authentication))

## Dependencies

| Package | Purpose |
|-|-|
| polars | DataFrame processing with lazy evaluation for the 1.77 GB dataset |
| kagglehub | Kaggle dataset download API |
