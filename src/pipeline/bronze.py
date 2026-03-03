"""Bronze layer — raw data ingestion from Kaggle.

Downloads the TMY3 dataset via kagglehub and copies files into data/bronze/.
Idempotent: skips download if all expected files are already present.
"""

from pathlib import Path
import shutil

BRONZE_DIR = Path("data/bronze")

EXPECTED_FILES = ["tmy3.csv", "TMY3_StationsMeta.csv"]
PDF_NAME = "43156.pdf"


def _find_file(search_dir: Path, name: str) -> Path | None:
    """Recursively find a file by name under search_dir."""
    for p in search_dir.rglob(name):
        return p
    return None


def run() -> Path:
    """Download TMY3 dataset and stage files in data/bronze/. Returns bronze dir path."""
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)

    # Check if we already have the data
    if all((BRONZE_DIR / f).exists() for f in EXPECTED_FILES):
        print("  bronze: all files present, skipping download")
        return BRONZE_DIR

    # Check for Kaggle credentials before attempting download
    kaggle_json = Path.home() / ".kaggle" / "kaggle.json"
    if not kaggle_json.exists():
        raise FileNotFoundError(
            f"Kaggle API credentials not found at {kaggle_json}. "
            "Download them from https://www.kaggle.com/settings → API → Create New Token"
        )

    # Download via kagglehub
    import kagglehub

    print("  bronze: downloading TMY3 dataset from Kaggle...")
    dataset_path = Path(kagglehub.dataset_download("us-doe/tmy3-solar"))
    print(f"  bronze: dataset cached at {dataset_path}")

    # Copy expected files into bronze/
    for name in EXPECTED_FILES:
        src = _find_file(dataset_path, name)
        if src is None:
            raise FileNotFoundError(f"Could not find {name} in downloaded dataset at {dataset_path}")
        dst = BRONZE_DIR / name
        if not dst.exists():
            print(f"  bronze: copying {name} ({src.stat().st_size / 1e6:.0f} MB)")
            shutil.copy2(src, dst)

    # Copy PDF manual into docs/ for reference
    docs_dir = Path("docs")
    docs_dir.mkdir(exist_ok=True)
    pdf_src = _find_file(dataset_path, PDF_NAME)
    if pdf_src and not (docs_dir / PDF_NAME).exists():
        print(f"  bronze: copying {PDF_NAME} to docs/")
        shutil.copy2(pdf_src, docs_dir / PDF_NAME)

    return BRONZE_DIR
