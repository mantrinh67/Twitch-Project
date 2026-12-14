from __future__ import annotations

import argparse
from collections.abc import Callable
from datetime import datetime, timezone
from functools import wraps
import importlib.util
import json
import logging
from pathlib import Path
import subprocess
import time
from typing import Any, TypeVar

from src.ingestion.collect_streams import DEFAULT_MAX_PAGES
from src.ingestion.run_ingestion import DEFAULT_MODE, run_pipeline
from src.ingestion.twitch_client import DEFAULT_MAX_WORKERS, setup_logger
from src.processing.build_marts import run_build_marts
from src.processing.clean_data import run_clean_pipeline
from src.processing.quality_checks import assert_quality_gate
from src.processing.research_stats import generate_executed_research_notebook
from src.warehouse.db import connect_postgres, init_warehouse_schemas
from src.warehouse.load_bronze import load_pending_snapshots
from src.warehouse.load_gold import load_gold_star_schema

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = PROJECT_ROOT / "dbt_twitch"
MARTS_VIEW_SQL = PROJECT_ROOT / "sql" / "init" / "03_init_analytical_marts.sql"
ORCHESTRATION_LOG = PROJECT_ROOT / "logs" / "orchestration_runs.jsonl"

F = TypeVar("F", bound=Callable[..., Any])
HAS_PREFECT = importlib.util.find_spec("prefect") is not None

logger = logging.getLogger("twitch_ingestion.orchestration")


def dag_task(name: str, retries: int = 2, retry_delay_seconds: float = 2.0) -> Callable[[F], F]:
    """Task decorator integrating Prefect @task when installed, with native retry fallback."""
    if HAS_PREFECT:
        from prefect import task as prefect_task

        return prefect_task(name=name, retries=retries, retry_delay_seconds=int(retry_delay_seconds))

    def decorator(fn: F) -> F:
        @wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            last_exc: Exception | None = None
            for attempt in range(1, retries + 2):
                t0 = time.perf_counter()
                try:
                    logger.info("[DAG TASK START] %s (attempt %d/%d)", name, attempt, retries + 1)
                    result = fn(*args, **kwargs)
                    logger.info(
                        "[DAG TASK DONE ] %s in %.2fs",
                        name,
                        time.perf_counter() - t0,
                    )
                    return result
                except ImportError:
                    # Missing optional driver/package should fail fast without sleeping
                    raise
                except Exception as exc:
                    last_exc = exc
                    logger.warning(
                        "[DAG TASK WARN ] %s failed on attempt %d: %s",
                        name,
                        attempt,
                        exc,
                    )
                    if attempt <= retries:
                        time.sleep(retry_delay_seconds)
            assert last_exc is not None
            raise last_exc

        return wrapper  # type: ignore[return-value]

    return decorator


@dag_task("1_ingest_api_to_bronze", retries=2, retry_delay_seconds=3.0)
def task_ingest_api(
    mode: str,
    max_pages: int | None,
    max_workers: int,
    skip_followers: bool,
    skip_videos: bool,
) -> str:
    return run_pipeline(
        mode=mode,
        max_pages=max_pages,
        max_workers=max_workers,
        skip_followers=skip_followers,
        skip_videos=skip_videos,
    )


@dag_task("2_clean_and_engineer_silver", retries=1)
def task_clean_silver() -> dict[str, Any]:
    return run_clean_pipeline()


@dag_task("3_data_quality_gate", retries=0)
def task_quality_gate(cleaned_tables: dict[str, Any]) -> int:
    checks = assert_quality_gate(cleaned_tables)
    return len(checks)


@dag_task("4_build_gold_marts_and_research", retries=1)
def task_build_marts_and_research() -> dict[str, int]:
    marts = run_build_marts()
    generate_executed_research_notebook()
    return {k: len(v) for k, v in marts.items()}


@dag_task("5_sync_postgres_warehouse", retries=2, retry_delay_seconds=2.0)
def task_sync_postgres() -> dict[str, Any]:
    conn = connect_postgres()
    try:
        init_warehouse_schemas(conn)
        bronze_snaps = load_pending_snapshots(conn)
        gold_counts = load_gold_star_schema(conn)
        if MARTS_VIEW_SQL.exists():
            init_warehouse_schemas(conn, MARTS_VIEW_SQL)
        return {"bronze_snapshots_loaded": bronze_snaps, "gold_tables": gold_counts}
    finally:
        conn.close()


@dag_task("6_run_dbt_build_and_test", retries=1)
def task_run_dbt() -> str:
    proc = subprocess.run(
        ["dbt", "build", "--profiles-dir", "."],
        cwd=str(DBT_DIR),
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout[-500:]


def execute_twitch_dag(
    mode: str = DEFAULT_MODE,
    skip_ingest: bool = False,
    skip_db: bool = False,
    run_dbt: bool = False,
    max_pages: int | None = DEFAULT_MAX_PAGES,
    max_workers: int = DEFAULT_MAX_WORKERS,
    skip_followers: bool = False,
    skip_videos: bool = False,
) -> dict[str, Any]:
    """Execute end-to-end Twitch Data Engineering & Analytics DAG with audit telemetry."""
    setup_logger()
    run_started = datetime.now(timezone.utc).isoformat()
    t0 = time.perf_counter()
    telemetry: dict[str, Any] = {
        "orchestrator": "prefect" if HAS_PREFECT else "native_dag_runner",
        "mode": mode,
        "started_at_utc": run_started,
        "status": "running",
        "stages": {},
    }

    try:
        if not skip_ingest:
            snap_id = task_ingest_api(
                mode=mode,
                max_pages=max_pages,
                max_workers=max_workers,
                skip_followers=skip_followers,
                skip_videos=skip_videos,
            )
            telemetry["stages"]["ingest_snapshot_id"] = snap_id
        else:
            telemetry["stages"]["ingest_snapshot_id"] = "skipped"

        cleaned = task_clean_silver()
        telemetry["stages"]["silver_rows"] = {k: len(v) for k, v in cleaned.items()}

        passed_checks = task_quality_gate(cleaned)
        telemetry["stages"]["quality_checks_passed"] = passed_checks

        mart_counts = task_build_marts_and_research()
        telemetry["stages"]["mart_rows"] = mart_counts

        if not skip_db:
            pg_summary = task_sync_postgres()
            telemetry["stages"]["postgres_sync"] = pg_summary
        else:
            telemetry["stages"]["postgres_sync"] = "skipped"

        if run_dbt:
            telemetry["stages"]["dbt_build"] = task_run_dbt()
        else:
            telemetry["stages"]["dbt_build"] = "skipped"

        telemetry["status"] = "completed"
    except Exception as exc:
        telemetry["status"] = "failed"
        telemetry["error"] = str(exc)
        raise
    finally:
        telemetry["elapsed_seconds"] = round(time.perf_counter() - t0, 2)
        ORCHESTRATION_LOG.parent.mkdir(parents=True, exist_ok=True)
        with ORCHESTRATION_LOG.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(telemetry, ensure_ascii=False) + "\n")
        logger.info("DAG Run Summary: %s", json.dumps(telemetry, ensure_ascii=False))

    return telemetry


if HAS_PREFECT:
    from prefect import flow as prefect_flow

    twitch_end_to_end_flow = prefect_flow(name="twitch-medallion-warehouse-dag")(
        execute_twitch_dag
    )
else:
    twitch_end_to_end_flow = execute_twitch_dag


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run end-to-end Twitch DE/DA Orchestration DAG")
    parser.add_argument(
        "--mode",
        type=str,
        choices=("fast", "full"),
        default=DEFAULT_MODE,
        help="Ingestion cadence mode: 'fast' (~20s intraday batch) or 'full' (100%% followers + VODs).",
    )
    parser.add_argument("--skip-ingest", action="store_true", help="Process existing local snapshots without calling Twitch API.")
    parser.add_argument("--skip-db", action="store_true", help="Skip PostgreSQL sync stage (local Parquet/CSV Silver & Marts only).")
    parser.add_argument("--run-dbt", action="store_true", help="Trigger `dbt build` against PostgreSQL after warehouse sync.")
    parser.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES)
    parser.add_argument("--max-workers", type=int, default=DEFAULT_MAX_WORKERS)
    parser.add_argument("--skip-followers", action="store_true")
    parser.add_argument("--skip-videos", action="store_true")
    args = parser.parse_args()

    twitch_end_to_end_flow(
        mode=args.mode,
        skip_ingest=args.skip_ingest,
        skip_db=args.skip_db,
        run_dbt=args.run_dbt,
        max_pages=None if args.max_pages <= 0 else args.max_pages,
        max_workers=args.max_workers,
        skip_followers=args.skip_followers,
        skip_videos=args.skip_videos,
    )
