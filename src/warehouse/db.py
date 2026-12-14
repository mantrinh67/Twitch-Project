from __future__ import annotations

from dataclasses import dataclass
import logging
import os
from pathlib import Path
from typing import Any
from urllib.parse import quote_plus

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_PATH = PROJECT_ROOT / ".env"
INIT_SQL_PATH = PROJECT_ROOT / "sql" / "init" / "01_init_schemas_and_bronze.sql"

load_dotenv(dotenv_path=ENV_PATH)

logger = logging.getLogger("twitch_ingestion.warehouse.db")


@dataclass(frozen=True)
class PostgresConfig:
    host: str = ""
    port: int = 5432
    database: str = ""
    user: str = ""
    password: str = ""
    sslmode: str = "prefer"

    @classmethod
    def from_env(cls) -> PostgresConfig:
        host = os.getenv("POSTGRES_HOST", "").strip()
        port = int(os.getenv("POSTGRES_PORT", "5432"))
        database = os.getenv("POSTGRES_DB", "").strip()
        user = os.getenv("POSTGRES_USER", "").strip()
        password = os.getenv("POSTGRES_PASSWORD", "").strip()
        sslmode = os.getenv("POSTGRES_SSLMODE", "prefer").strip() or "prefer"

        missing = [
            name
            for name, val in (
                ("POSTGRES_HOST", host),
                ("POSTGRES_DB", database),
                ("POSTGRES_USER", user),
                ("POSTGRES_PASSWORD", password),
            )
            if not val
        ]
        if missing:
            raise EnvironmentError(
                f"Missing required PostgreSQL environment variables: {', '.join(missing)}. "
                "Set them in .env (local) or GitHub Repository Secrets (CI/CD)."
            )

        return cls(
            host=host,
            port=port,
            database=database,
            user=user,
            password=password,
            sslmode=sslmode,
        )

    def sqlalchemy_url(self) -> str:
        pwd = quote_plus(self.password)
        base = f"postgresql+psycopg2://{self.user}:{pwd}@{self.host}:{self.port}/{self.database}"
        if self.sslmode and self.sslmode != "prefer":
            return f"{base}?sslmode={self.sslmode}"
        return base


def connect_postgres(config: PostgresConfig | None = None) -> Any:
    """Open a psycopg2 connection to the PostgreSQL Data Warehouse."""
    try:
        import psycopg2
    except ImportError as exc:
        raise ImportError(
            "psycopg2 is required to connect to PostgreSQL. "
            "Install it via: pip install psycopg2-binary"
        ) from exc

    cfg = config or PostgresConfig.from_env()
    conn = psycopg2.connect(
        host=cfg.host,
        port=cfg.port,
        dbname=cfg.database,
        user=cfg.user,
        password=cfg.password,
        sslmode=cfg.sslmode,
    )
    conn.autocommit = False
    return conn


def init_warehouse_schemas(conn: Any, sql_path: Path = INIT_SQL_PATH) -> None:
    """Idempotently initialize meta/bronze/silver/gold schemas & tables."""
    ddl_sql = sql_path.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(ddl_sql)
    conn.commit()
    logger.info("Initialized PostgreSQL schemas & Bronze DDL from %s.", sql_path.name)


def get_completed_snapshots(conn: Any) -> set[str]:
    """Return set of snapshot_ids already marked 'completed' in meta.ingestion_runs."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT snapshot_id FROM meta.ingestion_runs WHERE status = 'completed';"
        )
        rows = cur.fetchall()
    return {str(row[0]) for row in rows}


def mark_run_started(
    conn: Any,
    snapshot_id: str,
    partition_date: str,
    source_type: str,
) -> None:
    """Upsert watermark record as 'running' before starting transactional Bronze load."""
    sql = """
        INSERT INTO meta.ingestion_runs (
            snapshot_id, partition_date, source_type, status,
            streams_rows, creators_rows, games_rows, channels_rows, videos_rows,
            error_message, started_at, completed_at
        )
        VALUES (%s, %s, %s, 'running', 0, 0, 0, 0, 0, NULL, NOW(), NULL)
        ON CONFLICT (snapshot_id) DO UPDATE SET
            partition_date = EXCLUDED.partition_date,
            source_type    = EXCLUDED.source_type,
            status         = 'running',
            error_message  = NULL,
            started_at     = NOW(),
            completed_at   = NULL;
    """
    with conn.cursor() as cur:
        cur.execute(sql, (snapshot_id, partition_date, source_type))
    conn.commit()


def mark_run_completed(
    conn: Any,
    snapshot_id: str,
    row_counts: dict[str, int],
) -> None:
    """Update watermark status to 'completed' inside the active load transaction."""
    sql = """
        UPDATE meta.ingestion_runs
        SET status        = 'completed',
            streams_rows  = %s,
            creators_rows = %s,
            games_rows    = %s,
            channels_rows = %s,
            videos_rows   = %s,
            error_message = NULL,
            completed_at  = NOW()
        WHERE snapshot_id = %s;
    """
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                int(row_counts.get("streams", 0)),
                int(row_counts.get("creators", 0)),
                int(row_counts.get("games", 0)),
                int(row_counts.get("channels", 0)),
                int(row_counts.get("videos", 0)),
                snapshot_id,
            ),
        )


def mark_run_failed(
    conn: Any,
    snapshot_id: str,
    error_message: str,
) -> None:
    """Record failure reason in meta.ingestion_runs after rolling back partial writes."""
    sql = """
        UPDATE meta.ingestion_runs
        SET status        = 'failed',
            error_message = %s,
            completed_at  = NOW()
        WHERE snapshot_id = %s;
    """
    with conn.cursor() as cur:
        cur.execute(sql, (error_message[:2000], snapshot_id))
    conn.commit()
