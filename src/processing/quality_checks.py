from __future__ import annotations

from dataclasses import dataclass
import logging
from pathlib import Path

import pandas as pd

try:
    from src.ingestion.twitch_client import setup_logger
    from src.processing.clean_data import PROCESSED_DIR
except ImportError:
    from twitch_client import setup_logger  # type: ignore[no-redef]
    from clean_data import PROCESSED_DIR  # type: ignore[no-redef]

VALID_BROADCASTER_TYPES = frozenset({"partner", "affiliate", "normal"})

logger = logging.getLogger("twitch_ingestion.processing.quality")


@dataclass(frozen=True)
class QualityCheckResult:
    check_name: str
    passed: bool
    details: str


def validate_cleaned_datasets(
    tables: dict[str, pd.DataFrame],
    min_streams_per_snapshot: int = 10,
) -> list[QualityCheckResult]:
    """Run Data Contract & Referential Integrity checks on Silver/Gold tables."""
    results: list[QualityCheckResult] = []

    fs = tables.get("fact_streams", pd.DataFrame())
    fv = tables.get("fact_videos", pd.DataFrame())
    dc = tables.get("dim_creators", pd.DataFrame())
    dg = tables.get("dim_games", pd.DataFrame())
    dt = tables.get("dim_tags", pd.DataFrame())
    bt = tables.get("bridge_stream_tags", pd.DataFrame())

    # 1. Non-empty core tables
    core_non_empty = not fs.empty and not dc.empty and not dg.empty
    results.append(
        QualityCheckResult(
            "core_tables_non_empty",
            core_non_empty,
            f"streams={len(fs)}, creators={len(dc)}, games={len(dg)}",
        )
    )
    if not core_non_empty:
        return results

    # 2. Composite Primary Key uniqueness on fact_streams (snapshot_id, stream_id)
    dup_streams = int(fs.duplicated(subset=["snapshot_id", "stream_id"]).sum())
    results.append(
        QualityCheckResult(
            "fact_streams_pk_unique",
            dup_streams == 0,
            f"duplicate (snapshot_id, stream_id)={dup_streams}",
        )
    )

    # 3. Referential Integrity: fact_streams -> dim_creators & dim_games
    creator_match = float(fs["user_id"].astype(str).isin(set(dc["user_id"].astype(str))).mean())
    game_match = float(fs["game_id"].astype(str).isin(set(dg["game_id"].astype(str))).mean())
    results.append(
        QualityCheckResult(
            "fk_streams_to_creators",
            creator_match == 1.0,
            f"creator_match_rate={creator_match:.4%}",
        )
    )
    results.append(
        QualityCheckResult(
            "fk_streams_to_games",
            game_match == 1.0,
            f"game_match_rate={game_match:.4%}",
        )
    )

    # 4. Domain constraints: non-negative viewers, valid uppercase_ratio, accepted broadcaster_type
    neg_viewers = int((pd.to_numeric(fs["viewer_count"], errors="coerce") < 0).sum())
    bad_upper = int(
        (
            (pd.to_numeric(fs["uppercase_ratio"], errors="coerce") < 0.0)
            | (pd.to_numeric(fs["uppercase_ratio"], errors="coerce") > 1.0)
        ).sum()
    )
    invalid_btypes = set(dc["broadcaster_type"].astype(str).unique()) - VALID_BROADCASTER_TYPES
    results.append(
        QualityCheckResult(
            "viewer_count_non_negative",
            neg_viewers == 0,
            f"negative_viewer_rows={neg_viewers}",
        )
    )
    results.append(
        QualityCheckResult(
            "uppercase_ratio_in_unit_interval",
            bad_upper == 0,
            f"out_of_bounds_rows={bad_upper}",
        )
    )
    results.append(
        QualityCheckResult(
            "accepted_broadcaster_types",
            len(invalid_btypes) == 0,
            f"unexpected_types={sorted(invalid_btypes)}",
        )
    )

    # 5. Volume anomaly guard per snapshot
    per_snap_counts = fs.groupby("snapshot_id")["stream_id"].count()
    min_observed = int(per_snap_counts.min()) if not per_snap_counts.empty else 0
    results.append(
        QualityCheckResult(
            "snapshot_volume_threshold",
            min_observed >= min_streams_per_snapshot,
            f"min_streams_in_any_snapshot={min_observed} (threshold={min_streams_per_snapshot})",
        )
    )

    # 6. Bridge Tags 1NF uniqueness & FK integrity
    if not bt.empty:
        dup_bridge = int(bt.duplicated(subset=["snapshot_id", "stream_id", "tag_slug"]).sum())
        tag_fk_match = float(bt["tag_slug"].isin(set(dt["tag_slug"])).mean())
        results.append(
            QualityCheckResult(
                "bridge_tags_unique_and_fk_valid",
                dup_bridge == 0 and tag_fk_match == 1.0,
                f"dup_bridge={dup_bridge}, tag_fk_match={tag_fk_match:.4%}",
            )
        )

    # 7. VOD integrity checks
    if not fv.empty:
        dup_videos = int(fv.duplicated(subset=["snapshot_id", "video_id"]).sum())
        neg_vod = int(
            (
                (pd.to_numeric(fv["view_count"], errors="coerce") < 0)
                | (pd.to_numeric(fv["duration_seconds"], errors="coerce") < 0)
            ).sum()
        )
        # Ensure valid_completed_vod strictly excludes live_recording and short_fragment
        leaked_noise = int(
            (
                fv["is_valid_completed_vod"].astype(bool)
                & (fv["is_live_recording"].astype(bool) | fv["is_short_fragment"].astype(bool))
            ).sum()
        )
        results.append(
            QualityCheckResult(
                "fact_videos_integrity_and_noise_quarantine",
                dup_videos == 0 and neg_vod == 0 and leaked_noise == 0,
                f"dup_videos={dup_videos}, neg_vod={neg_vod}, leaked_noise={leaked_noise}",
            )
        )

    return results


def assert_quality_gate(
    tables: dict[str, pd.DataFrame],
    min_streams_per_snapshot: int = 10,
) -> list[QualityCheckResult]:
    """Execute quality checks and raise ValueError if any check fails."""
    results = validate_cleaned_datasets(
        tables, min_streams_per_snapshot=min_streams_per_snapshot
    )
    failed = [r for r in results if not r.passed]
    for r in results:
        status = "PASS" if r.passed else "FAIL"
        logger.info("[DQ %s] %s | %s", status, r.check_name, r.details)

    if failed:
        summary = "; ".join(f"{r.check_name} ({r.details})" for r in failed)
        raise ValueError(f"Data Quality Gate failed {len(failed)} check(s): {summary}")
    return results


def load_processed_tables(processed_dir: Path = PROCESSED_DIR) -> dict[str, pd.DataFrame]:
    names = (
        "fact_streams",
        "fact_videos",
        "dim_creators",
        "dim_games",
        "dim_tags",
        "bridge_stream_tags",
    )
    loaded: dict[str, pd.DataFrame] = {}
    for name in names:
        path = processed_dir / f"{name}.csv"
        loaded[name] = pd.read_csv(path, low_memory=False) if path.exists() else pd.DataFrame()
    return loaded


if __name__ == "__main__":
    setup_logger()
    tables = load_processed_tables()
    assert_quality_gate(tables)
