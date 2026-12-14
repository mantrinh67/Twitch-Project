from __future__ import annotations

import argparse
from datetime import datetime, timedelta
import logging
import time

try:
    from src.ingestion.collect_streams import DEFAULT_MAX_PAGES
    from src.ingestion.run_ingestion import DEFAULT_MODE, run_pipeline
    from src.ingestion.twitch_client import DEFAULT_MAX_WORKERS, setup_logger
except ImportError:
    from collect_streams import DEFAULT_MAX_PAGES  # type: ignore[no-redef]
    from run_ingestion import DEFAULT_MODE, run_pipeline  # type: ignore[no-redef]
    from twitch_client import DEFAULT_MAX_WORKERS, setup_logger  # type: ignore[no-redef]

# Production Multi-Cadence Schedule (6 daily slots across global Twitch prime windows):
# - 00:00 (default --full-slot): 'full' mode (100% streams + creators + games + channels + followers + VODs)
# - 04:00, 08:00, 12:00, 16:00, 20:00: 'fast' mode (~20s intraday 100% batch snapshots)
DEFAULT_DAILY_SLOTS = "00:00,04:00,08:00,12:00,16:00,20:00"
DEFAULT_FULL_SLOT = "00:00"

logger = logging.getLogger("twitch_ingestion.scheduler")


def parse_daily_slots(slots_str: str) -> list[tuple[int, int]]:
    """Parse comma-separated 'HH:MM,HH:MM' schedule slots into sorted unique (hour, minute) pairs."""
    parsed: set[tuple[int, int]] = set()
    for token in slots_str.split(","):
        cleaned = token.strip()
        if not cleaned:
            continue
        parts = cleaned.split(":")
        if len(parts) != 2:
            raise ValueError(f"Invalid HH:MM slot '{cleaned}'")
        hour, minute = int(parts[0]), int(parts[1])
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            raise ValueError(f"Out-of-range HH:MM slot '{cleaned}'")
        parsed.add((hour, minute))

    if not parsed:
        raise ValueError("At least one valid HH:MM slot is required.")
    return sorted(parsed)


def compute_next_slot_run(
    now: datetime,
    slots: list[tuple[int, int]],
) -> tuple[datetime, float]:
    """Compute the next upcoming wall-clock datetime and sleep duration in seconds."""
    candidates: list[datetime] = []
    for day_offset in (0, 1):
        base_date = (now + timedelta(days=day_offset)).date()
        for hour, minute in slots:
            candidate = datetime(
                base_date.year,
                base_date.month,
                base_date.day,
                hour,
                minute,
                0,
                tzinfo=now.tzinfo,
            )
            if candidate > now + timedelta(seconds=1):
                candidates.append(candidate)

    next_dt = min(candidates)
    delay_sec = max(0.0, (next_dt - now).total_seconds())
    return next_dt, delay_sec


def run_scheduler(
    slots_str: str = DEFAULT_DAILY_SLOTS,
    mode: str = DEFAULT_MODE,
    full_slot: str | None = DEFAULT_FULL_SLOT,
    interval_minutes: int | None = None,
    run_immediately: bool = False,
    max_runs: int | None = None,
    max_pages: int | None = DEFAULT_MAX_PAGES,
    videos_per_user: int = 20,
    write_csv: bool = True,
    max_workers: int = DEFAULT_MAX_WORKERS,
) -> None:
    setup_logger()
    slots = parse_daily_slots(slots_str) if not interval_minutes else []
    full_slot_pair = parse_daily_slots(full_slot)[0] if full_slot else None
    runs_completed = 0

    mode_desc = (
        f"every {interval_minutes} min (mode={mode})"
        if interval_minutes
        else f"daily slots [{slots_str}] (default={mode}, full_slot={full_slot})"
    )
    logger.info(
        "Started Twitch Production Multi-Cadence scheduler (%s | run_immediately=%s | max_runs=%s).",
        mode_desc,
        run_immediately,
        max_runs,
    )

    first_loop = True
    while True:
        if max_runs is not None and runs_completed >= max_runs:
            logger.info("Reached max_runs=%d. Stopping scheduler.", max_runs)
            break

        run_mode = mode
        if first_loop and run_immediately:
            first_loop = False
        else:
            first_loop = False
            now = datetime.now().astimezone()
            if interval_minutes and interval_minutes > 0:
                delay_sec = float(interval_minutes * 60)
                next_dt = now + timedelta(seconds=delay_sec)
            else:
                next_dt, delay_sec = compute_next_slot_run(now, slots)
                if full_slot_pair is not None and (next_dt.hour, next_dt.minute) == full_slot_pair:
                    run_mode = "full"

            logger.info(
                "Next scheduled snapshot [mode=%s] at %s (sleeping %.1f minutes)...",
                run_mode,
                next_dt.strftime("%Y-%m-%d %H:%M:%S %Z"),
                delay_sec / 60.0,
            )
            time.sleep(delay_sec)

        try:
            run_pipeline(
                mode=run_mode,
                max_pages=max_pages,
                videos_per_user=videos_per_user,
                write_csv=write_csv,
                max_workers=max_workers,
            )
        except Exception as exc:
            logger.exception("Scheduled snapshot run [mode=%s] failed: %s", run_mode, exc)

        runs_completed += 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Run Production Multi-Cadence Twitch Bronze ingestion on a recurring schedule"
    )
    parser.add_argument(
        "--slots",
        type=str,
        default=DEFAULT_DAILY_SLOTS,
        help=f"Comma-separated local HH:MM run times (default: '{DEFAULT_DAILY_SLOTS}').",
    )
    parser.add_argument(
        "--mode",
        type=str,
        choices=("fast", "full"),
        default=DEFAULT_MODE,
        help="Default cadence mode for intraday slots ('fast' or 'full', default: 'fast').",
    )
    parser.add_argument(
        "--full-slot",
        type=str,
        default=DEFAULT_FULL_SLOT,
        help="Daily HH:MM slot that runs 100%% 'full' enrichment (default: '00:00'). Pass '' to disable.",
    )
    parser.add_argument(
        "--interval-minutes",
        type=int,
        default=0,
        help="Optional fixed interval in minutes (overrides --slots when > 0, e.g. 30 or 240).",
    )
    parser.add_argument(
        "--run-immediately",
        action="store_true",
        help="Trigger one snapshot immediately upon startup before waiting for next slot.",
    )
    parser.add_argument(
        "--max-runs",
        type=int,
        default=0,
        help="Optional cap on number of scheduled runs (0 = run indefinitely).",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=DEFAULT_MAX_PAGES,
        help="Max pages of live streams (default: 30).",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=DEFAULT_MAX_WORKERS,
        help="Concurrent worker threads (default: 8).",
    )
    parser.add_argument(
        "--no-csv",
        action="store_true",
        help="Write only Bronze Parquet partitions without legacy CSV copies.",
    )
    args = parser.parse_args()

    run_scheduler(
        slots_str=args.slots,
        mode=args.mode,
        full_slot=args.full_slot.strip() or None,
        interval_minutes=args.interval_minutes if args.interval_minutes > 0 else None,
        run_immediately=args.run_immediately,
        max_runs=args.max_runs if args.max_runs > 0 else None,
        max_pages=None if args.max_pages <= 0 else args.max_pages,
        write_csv=not args.no_csv,
        max_workers=args.max_workers,
    )
