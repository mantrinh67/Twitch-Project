from __future__ import annotations

import argparse
import ast
from datetime import datetime, timezone
import importlib.util
import json
import logging
from pathlib import Path
import re
from typing import Any

import numpy as np
import pandas as pd

try:
    from src.ingestion.twitch_client import setup_logger
except ImportError:
    from twitch_client import setup_logger  # type: ignore[no-redef]

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_SNAPSHOTS_DIR = PROJECT_ROOT / "data" / "raw" / "snapshots"
BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"
MANIFEST_FILENAME = "_manifest.json"

SNAPSHOT_DATE_RE = re.compile(r"^(\d{4})(\d{2})(\d{2})_")

STRING_ID_COLS = (
    "id",
    "stream_id",
    "video_id",
    "user_id",
    "broadcaster_id",
    "game_id",
    "igdb_id",
)
LIST_COLS = (
    "tags",
    "tag_ids",
    "content_classification_labels",
)
NULLABLE_INT_COLS = (
    "viewer_count",
    "view_count",
    "delay",
    "follower_count",
)
BOOL_COLS = (
    "is_mature",
    "is_branded_content",
    "follower_sampled",
)

RAW_CSV_TO_DATASET = {
    "streams.csv": "streams",
    "creators.csv": "creators",
    "games.csv": "games",
    "channels.csv": "channels",
    "videos.csv": "videos",
}

logger = logging.getLogger("twitch_ingestion.bronze")


def detect_parquet_engine() -> str | None:
    """Return available Parquet engine ('pyarrow' or 'fastparquet'), or None."""
    if importlib.util.find_spec("pyarrow") is not None:
        return "pyarrow"
    if importlib.util.find_spec("fastparquet") is not None:
        return "fastparquet"
    return None


def extract_partition_date(snapshot_id: str) -> str:
    """Extract YYYY-MM-DD partition key from snapshot_id ('YYYYMMDD_HHMMSSZ')."""
    match = SNAPSHOT_DATE_RE.match(str(snapshot_id).strip())
    if match:
        return f"{match.group(1)}-{match.group(2)}-{match.group(3)}"
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def get_bronze_partition_dir(
    snapshot_id: str,
    bronze_root: Path = BRONZE_DIR,
) -> Path:
    """Build Hive-partitioned Bronze path: data/bronze/dt=YYYY-MM-DD/snapshot_id=..."""
    dt_str = extract_partition_date(snapshot_id)
    return bronze_root / f"dt={dt_str}" / f"snapshot_id={snapshot_id}"


def _clean_string_id(series: pd.Series) -> pd.Series:
    cleaned = (
        series.fillna("")
        .astype(str)
        .str.strip()
        .str.replace(r"\.0$", "", regex=True)
    )
    return cleaned.replace({"nan": "", "None": "", "<NA>": ""}).astype("string")


def _parse_list_cell(val: object) -> list[str]:
    if isinstance(val, (list, tuple, np.ndarray)):
        return [str(x).strip() for x in val if x is not None and str(x).strip()]
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return []
    text = str(val).strip()
    if not text or text in ("nan", "None", "[]"):
        return []
    if text.startswith("[") and text.endswith("]"):
        try:
            parsed = ast.literal_eval(text)
            if isinstance(parsed, list):
                return [str(x).strip() for x in parsed if str(x).strip()]
        except (ValueError, SyntaxError):
            pass
    return [text]


def _parse_bool_series(series: pd.Series) -> pd.Series:
    def _to_bool(val: object) -> bool | None:
        if val is None or pd.isna(val):
            return None
        if isinstance(val, bool):
            return val
        lowered = str(val).strip().lower()
        if lowered in ("true", "1", "yes"):
            return True
        if lowered in ("false", "0", "no"):
            return False
        return None

    return series.map(_to_bool).astype("boolean")


def normalize_bronze_dataframe(
    df: pd.DataFrame,
    snapshot_id: str,
) -> pd.DataFrame:
    """Normalize schema types so live API and CSV-backfilled Parquet partitions match."""
    if df.empty:
        return df.copy()

    out = df.copy()

    for col in STRING_ID_COLS:
        if col in out.columns:
            out[col] = _clean_string_id(out[col])

    for col in LIST_COLS:
        if col in out.columns:
            out[col] = out[col].map(_parse_list_cell)

    for col in NULLABLE_INT_COLS:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("Int64")

    for col in BOOL_COLS:
        if col in out.columns:
            out[col] = _parse_bool_series(out[col])

    out["snapshot_id"] = pd.Series(
        [snapshot_id] * len(out), index=out.index, dtype="string"
    )
    out["dt"] = pd.Series(
        [extract_partition_date(snapshot_id)] * len(out),
        index=out.index,
        dtype="string",
    )
    return out


def write_bronze_parquet(
    df: pd.DataFrame,
    dataset_name: str,
    snapshot_id: str,
    bronze_root: Path = BRONZE_DIR,
) -> Path | None:
    """Write normalized DataFrame to Hive-partitioned Snappy Parquet in Bronze layer."""
    if df.empty:
        return None

    engine = detect_parquet_engine()
    if engine is None:
        raise ImportError(
            "Missing Parquet engine ('pyarrow' or 'fastparquet'). "
            "Install it in your active environment via: pip install pyarrow"
        )

    normalized = normalize_bronze_dataframe(df, snapshot_id=snapshot_id)
    part_dir = get_bronze_partition_dir(snapshot_id, bronze_root=bronze_root)
    part_dir.mkdir(parents=True, exist_ok=True)

    out_path = part_dir / f"{dataset_name}.parquet"
    normalized.to_parquet(
        out_path,
        engine=engine,
        compression="snappy",
        index=False,
    )
    return out_path


def write_bronze_manifest(
    snapshot_id: str,
    table_metrics: dict[str, dict[str, Any]],
    elapsed_seconds: float | None = None,
    source: str = "live_api",
    bronze_root: Path = BRONZE_DIR,
) -> Path:
    """Write atomic _manifest.json commit marker for downstream incremental Warehouse loads."""
    part_dir = get_bronze_partition_dir(snapshot_id, bronze_root=bronze_root)
    part_dir.mkdir(parents=True, exist_ok=True)

    manifest: dict[str, Any] = {
        "snapshot_id": snapshot_id,
        "dt": extract_partition_date(snapshot_id),
        "source": source,
        "written_at_utc": datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": round(elapsed_seconds, 2) if elapsed_seconds is not None else None,
        "tables": table_metrics,
    }

    manifest_path = part_dir / MANIFEST_FILENAME
    manifest_path.write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    return manifest_path


def backfill_raw_snapshots_to_bronze(
    raw_snapshots_dir: Path = RAW_SNAPSHOTS_DIR,
    bronze_root: Path = BRONZE_DIR,
    overwrite: bool = False,
) -> int:
    """Convert historical CSV snapshots in data/raw/snapshots/* into Bronze Parquet partitions."""
    if not raw_snapshots_dir.exists():
        logger.warning("Raw snapshots directory not found: %s", raw_snapshots_dir)
        return 0

    snapshot_folders = sorted(p for p in raw_snapshots_dir.iterdir() if p.is_dir())
    converted = 0

    for folder in snapshot_folders:
        snapshot_id = folder.name
        part_dir = get_bronze_partition_dir(snapshot_id, bronze_root=bronze_root)
        manifest_path = part_dir / MANIFEST_FILENAME

        if manifest_path.exists() and not overwrite:
            logger.info("Skipping already-backfilled snapshot: %s", snapshot_id)
            continue

        csv_bytes_total = 0
        parquet_bytes_total = 0
        table_metrics: dict[str, dict[str, Any]] = {}

        for csv_name, dataset_name in RAW_CSV_TO_DATASET.items():
            csv_path = folder / csv_name
            if not csv_path.exists():
                continue

            raw_df = pd.read_csv(csv_path, dtype=str)
            if raw_df.empty:
                continue

            csv_bytes = csv_path.stat().st_size
            parquet_path = write_bronze_parquet(
                raw_df,
                dataset_name=dataset_name,
                snapshot_id=snapshot_id,
                bronze_root=bronze_root,
            )
            if parquet_path is not None and parquet_path.exists():
                pq_bytes = parquet_path.stat().st_size
                csv_bytes_total += csv_bytes
                parquet_bytes_total += pq_bytes
                table_metrics[dataset_name] = {
                    "rows": len(raw_df),
                    "columns": len(raw_df.columns),
                    "file": parquet_path.name,
                    "bytes": pq_bytes,
                }

        if table_metrics:
            write_bronze_manifest(
                snapshot_id=snapshot_id,
                table_metrics=table_metrics,
                source="csv_backfill",
                bronze_root=bronze_root,
            )
            ratio = (
                (1.0 - parquet_bytes_total / csv_bytes_total) * 100.0
                if csv_bytes_total > 0
                else 0.0
            )
            logger.info(
                "Backfilled snapshot %s -> %s (%d tables, CSV=%.1fKB -> Parquet=%.1fKB, saved %.1f%%)",
                snapshot_id,
                part_dir,
                len(table_metrics),
                csv_bytes_total / 1024.0,
                parquet_bytes_total / 1024.0,
                ratio,
            )
            converted += 1

    return converted


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Backfill historical CSV snapshots into partitioned Bronze Parquet"
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Re-convert snapshots even if _manifest.json already exists.",
    )
    args = parser.parse_args()

    setup_logger()
    count = backfill_raw_snapshots_to_bronze(overwrite=args.overwrite)
    logger.info("Bronze backfill complete: %d snapshot(s) converted.", count)
