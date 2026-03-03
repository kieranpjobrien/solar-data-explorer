"""US electricity market reference data.

Maps US states to their primary ISO/RTO region and each region's
settlement interval. Used by silver layer to tag stations with market
context and interpolate hourly data to settlement resolution.

Simplifications:
- States that span multiple ISOs (e.g. Texas: ERCOT + SPP + MISO) are
  assigned their majority/primary ISO. See docs/design_notes.md.
- Southeast states are tagged "SERC" (NERC reliability region, no wholesale market).
- Non-contiguous US (HI, AK) and territories are tagged by grid ("AKGD", "HECO", "PREPA").
"""

# Primary ISO/RTO region for each US state (2-letter abbreviation).
# Where a state spans multiple ISOs, the dominant one is used.
STATE_TO_ISO: dict[str, str] = {
    # ISO-NE (New England)
    "CT": "ISO-NE", "MA": "ISO-NE", "ME": "ISO-NE",
    "NH": "ISO-NE", "RI": "ISO-NE", "VT": "ISO-NE",
    # NYISO
    "NY": "NYISO",
    # PJM (Mid-Atlantic / Ohio Valley)
    "DC": "PJM", "DE": "PJM", "IL": "PJM", "IN": "PJM",
    "KY": "PJM", "MD": "PJM", "MI": "PJM", "NC": "PJM",
    "NJ": "PJM", "OH": "PJM", "PA": "PJM", "TN": "PJM",
    "VA": "PJM", "WV": "PJM",
    # MISO (Midwest / South)
    "AR": "MISO", "IA": "MISO", "LA": "MISO", "MN": "MISO",
    "MO": "MISO", "MS": "MISO", "MT": "MISO", "ND": "MISO",
    "SD": "MISO", "WI": "MISO",
    # SPP (Great Plains)
    "KS": "SPP", "NE": "SPP", "NM": "SPP", "OK": "SPP",
    # ERCOT (Texas — majority of load)
    "TX": "ERCOT",
    # CAISO (California)
    "CA": "CAISO",
    # WECC non-CAISO (no single ISO — use WECC as label)
    "AZ": "WECC", "CO": "WECC", "ID": "WECC", "NV": "WECC",
    "OR": "WECC", "UT": "WECC", "WA": "WECC", "WY": "WECC",
    # SERC (Southeast — no ISO, NERC reliability region)
    "AL": "SERC", "FL": "SERC", "GA": "SERC", "SC": "SERC",
    # Non-contiguous / territories (separate grids)
    "AK": "AKGD", "HI": "HECO", "GU": "GU", "PR": "PREPA", "VI": "VI",
}

# Real-time market settlement interval in minutes per ISO/RTO.
# WECC and NONE don't have a unified market — use 60 (hourly, no interpolation).
ISO_SETTLEMENT_MINUTES: dict[str, int] = {
    "CAISO": 5,
    "ERCOT": 15,
    "PJM": 5,
    "MISO": 5,
    "SPP": 5,
    "NYISO": 5,
    "ISO-NE": 5,
    "WECC": 60,
    "SERC": 60,
    "AKGD": 60,
    "HECO": 60,
    "GU": 60,
    "PREPA": 60,
    "VI": 60,
}


def get_iso_region(state: str) -> str:
    """Return ISO/RTO region for a US state abbreviation."""
    return STATE_TO_ISO.get(state.upper().strip(), "NONE")


def get_settlement_minutes(iso_region: str) -> int:
    """Return settlement interval in minutes for an ISO/RTO region."""
    return ISO_SETTLEMENT_MINUTES.get(iso_region, 60)
