from __future__ import annotations

import argparse
import ast
from dataclasses import dataclass
import json
import logging
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

try:
    from src.ingestion.bronze_storage import (
        BRONZE_DIR,
        RAW_SNAPSHOTS_DIR,
        detect_parquet_engine,
        extract_partition_date,
        normalize_bronze_dataframe,
    )
    from src.ingestion.twitch_client import setup_logger
    from src.warehouse.db import (
        connect_postgres,
        get_completed_snapshots,
        init_warehouse_schemas,
        mark_run_completed,
        mark_run_failed,
        mark_run_started,
    )
except ImportError:
    from bronze_storage import (  # type: ignore[no-redef]
        BRONZE_DIR,
        RAW_SNAPSHOTS_DIR,
        detect_parquet_engine,
        extract_partition_date,
        normalize_bronze_dataframe,
    )
    from twitch_client import setup_logger  # type: ignore[no-redef]
    from db import (  # type: ignore[no-redef]
        connect_postgres,
        get_completed_snapshots,
        init_warehouse_schemas,
        mark_run_completed,
        mark_run_failed,
        mark_run_started,
    )

logger = logging.getLogger("twitch_ingestion.warehouse.load_bronze")


@dataclass(frozen=True)
class BronzeTableSpec:
    dataset_name: str
    target_table: str
    pk_col: str
    columns: tuple[str, ...]
    jsonb_cols: frozenset[str] = frozenset()


@dataclass(frozen=True)
class SnapshotSource:
    snapshot_id: str
    partition_date: str
    source_type: str  # 'bronze_parquet' or 'raw_csv'
    directory: Path


BRONZE_TABLE_SPECS: tuple[BronzeTableSpec, ...] = (
    BronzeTableSpec(
        dataset_name="streams",
        target_table="bronze.raw_streams",
        pk_col="id",
        columns=(
            "snapshot_id",
            "id",
            "user_id",
            "user_login",
            "user_name",
            "game_id",
            "game_name",
            "type",
            "title",
            "viewer_count",
            "started_at",
            "language",
            "thumbnail_url",
            "tag_ids",
            "tags",
            "is_mature",
            "collected_at",
        ),
        jsonb_cols=frozenset({"tag_ids", "tags"}),
    ),
    BronzeTableSpec(
        dataset_name="creators",
        target_table="bronze.raw_creators",
        pk_col="id",
        columns=(
            "snapshot_id",
            "id",
            "login",
            "display_name",
            "type",
            "broadcaster_type",
            "description",
            "profile_image_url",
            "offline_image_url",
            "view_count",
            "created_at",
            "collected_at",
        ),
    ),
    BronzeTableSpec(
        dataset_name="games",
        target_table="bronze.raw_games",
        pk_col="id",
        columns=(
            "snapshot_id",
            "id",
            "name",
            "box_art_url",
            "igdb_id",
            "collected_at",
        ),
    ),
    BronzeTableSpec(
        dataset_name="channels",
        target_table="bronze.raw_channels",
        pk_col="broadcaster_id",
        columns=(
            "snapshot_id",
            "broadcaster_id",
            "broadcaster_login",
            "broadcaster_name",
            "broadcaster_language",
            "game_id",
            "game_name",
            "title",
            "delay",
            "tags",
            "content_classification_labels",
            "is_branded_content",
            "follower_count",
            "follower_sampled",
            "collected_at",
        ),
        jsonb_cols=frozenset({"tags", "content_classification_labels"}),
    ),
    BronzeTableSpec(
        dataset_name="videos",
        target_table="bronze.raw_videos",
        pk_col="id",
        columns=(
            "snapshot_id",
            "id",
            "stream_id",
            "user_id",
            "user_login",
            "user_name",
            "title",
            "description",
            "created_at",
            "published_at",
            "url",
            "thumbnail_url",
            "viewable",
            "view_count",
            "language",
            "type",
            "duration",
            "muted_segments",
            "collected_at",
        ),
        jsonb_cols=frozenset({"muted_segments"}),
    ),
)


def discover_available_snapshots(
    bronze_root: Path = BRONZE_DIR,
    raw_snapshots_dir: Path = RAW_SNAPSHOTS_DIR,
) -> list[SnapshotSource]:
    """Discover all local snapshots, preferring Bronze Parquet over Raw CSV."""
    found: dict[str, SnapshotSource] = {}

    if raw_snapshots_dir.exists():
        for folder in sorted(raw_snapshots_dir.iterdir()):
            if folder.is_dir() and any(folder.glob("*.csv")):
                snap_id = folder.name
                found[snap_id] = SnapshotSource(
                    snapshot_id=snap_id,
                    partition_date=extract_partition_date(snap_id),
                    source_type="raw_csv",
                    directory=folder,
                )

    if bronze_root.exists():
        for part_dir in sorted(bronze_root.glob("dt=*/snapshot_id=*")):
            if part_dir.is_dir() and any(part_dir.glob("*.parquet")):
                snap_id = part_dir.name.removeprefix("snapshot_id=")
                found[snap_id] = SnapshotSource(
                    snapshot_id=snap_id,
                    partition_date=extract_partition_date(snap_id),
                    source_type="bronze_parquet",
                    directory=part_dir,
                )

    return [found[k] for k in sorted(found)]


def _serialize_jsonb_value(val: object) -> str | None:
    if val is None:
        return None
    if isinstance(val, np.ndarray):
        return json.dumps(val.tolist(), ensure_ascii=False)
    if isinstance(val, (list, dict)):
        return json.dumps(val, ensure_ascii=False)
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass

    text = str(val).strip()
    if not text or text in ("nan", "None", "<NA>"):
        return None
    if (text.startswith("[") and text.endswith("]")) or (
        text.startswith("{") and text.endswith("}")
    ):
        try:
            parsed = json.loads(text)
            return json.dumps(parsed, ensure_ascii=False)
        except json.JSONDecodeError:
            try:
                parsed = ast.literal_eval(text)
                return json.dumps(parsed, ensure_ascii=False)
            except (ValueError, SyntaxError):
                pass
    return json.dumps([text], ensure_ascii=False)


def _serialize_scalar_value(val: object) -> Any:
    if val is None:
        return None
    if isinstance(val, bool):
        return bool(val)
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass

    # Convert numpy / pandas scalar wrappers to pure Python primitives for psycopg2
    if hasattr(val, "item") and callable(val.item):
        val = val.item()
    if isinstance(val, str):
        stripped = val.strip()
        return None if stripped in ("", "nan", "None", "<NA>", "NaT") else stripped
    return val


def prepare_table_records(
    df: pd.DataFrame,
    spec: BronzeTableSpec,
    snapshot_id: str,
) -> list[tuple[Any, ...]]:
    """Normalize, deduplicate on PK, and convert DataFrame rows into SQL-safe tuples."""
    if df.empty:
        return []

    norm = normalize_bronze_dataframe(df, snapshot_id=snapshot_id)
    if spec.pk_col not in norm.columns:
        return []

    norm = norm[norm[spec.pk_col].notna() & (norm[spec.pk_col].astype(str).str.strip() != "")]
    norm = norm.drop_duplicates(subset=[spec.pk_col], keep="last").reset_index(drop=True)
    if norm.empty:
        return []

    for col in spec.columns:
        if col not in norm.columns:
            norm[col] = None

    records: list[tuple[Any, ...]] = []
    subset = norm[list(spec.columns)]
    for row in subset.itertuples(index=False, name=None):
        converted = tuple(
            _serialize_jsonb_value(cell)
            if col in spec.jsonb_cols
            else _serialize_scalar_value(cell)
            for col, cell in zip(spec.columns, row)
        )
        records.append(converted)
    return records


def _read_snapshot_dataset(
    source: SnapshotSource,
    dataset_name: str,
) -> pd.DataFrame:
    if source.source_type == "bronze_parquet":
        pq_file = source.directory / f"{dataset_name}.parquet"
        if not pq_file.exists():
            return pd.DataFrame()
        engine = detect_parquet_engine()
        if engine is None:
            raise ImportError(
                "pyarrow is required to read Bronze Parquet files. Run: pip install pyarrow"
            )
        return pd.read_parquet(pq_file, engine=engine)

    csv_file = source.directory / f"{dataset_name}.csv"
    if not csv_file.exists():
        return pd.DataFrame()
    return pd.read_csv(csv_file, dtype=str)


def _bulk_insert_rows(
    cur: Any,
    spec: BronzeTableSpec,
    records: list[tuple[Any, ...]],
    page_size: int = 1000,
) -> None:
    if not records:
        return

    cols_sql = ", ".join(spec.columns)
    is_real_psycopg2 = type(cur).__module__.startswith("psycopg2")
    if is_real_psycopg2:
        from psycopg2.extras import execute_values

        insert_sql = f"INSERT INTO {spec.target_table} ({cols_sql}) VALUES %s"
        execute_values(cur, insert_sql, records, page_size=page_size)
    else:
        placeholders = ", ".join(["%s"] * len(spec.columns))
        insert_sql = (
            f"INSERT INTO {spec.target_table} ({cols_sql}) VALUES ({placeholders})"
        )
        cur.executemany(insert_sql, records)


def load_snapshot_transaction(
    conn: Any,
    source: SnapshotSource,
) -> dict[str, int]:
    """Atomically load all 5 Bronze tables for one snapshot with idempotent cleanup."""
    mark_run_started(
        conn,
        snapshot_id=source.snapshot_id,
        partition_date=source.partition_date,
        source_type=source.source_type,
    )

    row_counts: dict[str, int] = {}
    try:
        with conn.cursor() as cur:
            for spec in BRONZE_TABLE_SPECS:
                # Idempotent guarantee: purge any previous rows for this snapshot_id
                cur.execute(
                    f"DELETE FROM {spec.target_table} WHERE snapshot_id = %s;",
                    (source.snapshot_id,),
                )

                df = _read_snapshot_dataset(source, spec.dataset_name)
                records = prepare_table_records(df, spec, snapshot_id=source.snapshot_id)
                _bulk_insert_rows(cur, spec, records)
                row_counts[spec.dataset_name] = len(records)

        mark_run_completed(conn, snapshot_id=source.snapshot_id, row_counts=row_counts)
        conn.commit()
        logger.info(
            "Loaded snapshot %s (%s) -> PostgreSQL bronze.* | counts=%s",
            source.snapshot_id,
            source.source_type,
            row_counts,
        )
        return row_counts
    except Exception as exc:
        conn.rollback()
        mark_run_failed(conn, snapshot_id=source.snapshot_id, error_message=str(exc))
        logger.exception("Rolled back failed snapshot %s: %s", source.snapshot_id, exc)
        raise


def load_pending_snapshots(
    conn: Any,
    bronze_root: Path = BRONZE_DIR,
    raw_snapshots_dir: Path = RAW_SNAPSHOTS_DIR,
    force_reload: bool = False,
    target_snapshot_id: str | None = None,
) -> int:
    """Incrementally load only unprocessed snapshots based on meta.ingestion_runs watermark."""
    sources = discover_available_snapshots(
        bronze_root=bronze_root,
        raw_snapshots_dir=raw_snapshots_dir,
    )
    if target_snapshot_id:
        sources = [s for s in sources if s.snapshot_id == target_snapshot_id]

    if not sources:
        logger.info("No local snapshots found to load.")
        return 0

    completed = set() if force_reload else get_completed_snapshots(conn)
    pending = [s for s in sources if s.snapshot_id not in completed]

    if not pending:
        logger.info(
            "All %d discovered snapshot(s) are already marked 'completed' in meta.ingestion_runs.",
            len(sources),
        )
        return 0

    logger.info(
        "Found %d pending snapshot(s) to load (skipping %d already completed).",
        len(pending),
        len(sources) - len(pending),
    )

    loaded_count = 0
    for src in pending:
        load_snapshot_transaction(conn, src)
        loaded_count += 1

    return loaded_count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Incrementally load Bronze snapshots into PostgreSQL Data Warehouse"
    )
    parser.add_argument(
        "--force-reload",
        action="store_true",
        help="Reload snapshots even if already marked 'completed' in meta.ingestion_runs.",
    )
    parser.add_argument(
        "--snapshot-id",
        type=str,
        default="",
        help="Optional specific snapshot_id (e.g. 20261209_100741Z) to load.",
    )
    args = parser.parse_args()

    setup_logger()
    connection = connect_postgres()
    try:
        init_warehouse_schemas(connection)
        loaded = load_pending_snapshots(
            connection,
            force_reload=args.force_reload,
            target_snapshot_id=args.snapshot_id.strip() or None,
        )
        logger.info("Warehouse Bronze load finished: %d snapshot(s) loaded.", loaded)
    finally:
        connection.close()
