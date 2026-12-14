from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
import logging
import os
from pathlib import Path
import threading
import time
from typing import Any, TypeVar

from dotenv import load_dotenv
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_PATH = PROJECT_ROOT / ".env"
LOG_PATH = PROJECT_ROOT / "logs" / "ingestion.log"

load_dotenv(dotenv_path=ENV_PATH)

CLIENT_ID = os.getenv("TWITCH_CLIENT_ID")
CLIENT_SECRET = os.getenv("TWITCH_CLIENT_SECRET")
TOKEN_URL = "https://id.twitch.tv/oauth2/token"

DEFAULT_MAX_WORKERS = 8
DEFAULT_TIMEOUT = 15

T = TypeVar("T")
R = TypeVar("R")

logger = logging.getLogger("twitch_ingestion.client")

_access_token: str | None = None
_token_expires_at: float = 0.0
_token_lock = threading.Lock()


def setup_logger(name: str = "twitch_ingestion") -> logging.Logger:
    """Configure centralized file + console logger for the ingestion package."""
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    root_logger = logging.getLogger("twitch_ingestion")
    root_logger.setLevel(logging.INFO)

    if not root_logger.handlers:
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        file_handler = logging.FileHandler(LOG_PATH, encoding="utf-8")
        file_handler.setFormatter(formatter)

        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)

        root_logger.addHandler(file_handler)
        root_logger.addHandler(console_handler)

    return logging.getLogger(name)


def _build_retry_adapter(pool_maxsize: int = 20) -> HTTPAdapter:
    retry_strategy = Retry(
        total=4,
        connect=3,
        read=3,
        backoff_factor=1.0,  # Exponential backoff: 1s -> 2s -> 4s -> 8s on 5xx
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=frozenset(["GET", "POST"]),
        respect_retry_after_header=True,
    )
    return HTTPAdapter(
        pool_connections=pool_maxsize,
        pool_maxsize=pool_maxsize,
        max_retries=retry_strategy,
    )


def get_access_token(
    force_refresh: bool = False,
    stale_token: str | None = None,
) -> str:
    """Thread-safe OAuth2 client-credentials token retrieval with caching.

    When stale_token is provided under force_refresh=True, only refreshes if the
    cached token still equals stale_token (prevents concurrent 401 token stampedes).
    """
    global _access_token, _token_expires_at

    now = time.time()
    if not force_refresh and _access_token and now < _token_expires_at:
        return _access_token

    with _token_lock:
        now = time.time()
        if _access_token and now < _token_expires_at:
            if not force_refresh:
                return _access_token
            if stale_token is not None and _access_token != stale_token:
                return _access_token

        client_id = os.getenv("TWITCH_CLIENT_ID") or CLIENT_ID
        client_secret = os.getenv("TWITCH_CLIENT_SECRET") or CLIENT_SECRET
        if not client_id or not client_secret:
            raise ValueError(
                f"Missing TWITCH_CLIENT_ID or TWITCH_CLIENT_SECRET in {ENV_PATH}"
            )

        payload = {
            "client_id": client_id,
            "client_secret": client_secret,
            "grant_type": "client_credentials",
        }

        with requests.Session() as auth_session:
            auth_session.mount("https://", _build_retry_adapter(pool_maxsize=2))
            response = auth_session.post(TOKEN_URL, data=payload, timeout=DEFAULT_TIMEOUT)
            response.raise_for_status()

        data = response.json()
        _access_token = data["access_token"]
        _token_expires_at = time.time() + float(data.get("expires_in", 3600)) - 60
        logger.info("Refreshed Twitch OAuth2 access token.")
        return _access_token


def get_headers(
    force_refresh: bool = False,
    stale_token: str | None = None,
) -> dict[str, str]:
    token = get_access_token(force_refresh=force_refresh, stale_token=stale_token)
    client_id = os.getenv("TWITCH_CLIENT_ID") or CLIENT_ID or ""
    return {
        "Client-ID": client_id,
        "Authorization": f"Bearer {token}",
    }


def create_session(pool_maxsize: int = 20) -> requests.Session:
    """Create a requests.Session preconfigured with 5xx Retry & connection pooling."""
    session = requests.Session()
    session.mount("https://", _build_retry_adapter(pool_maxsize=pool_maxsize))
    session.headers.update(get_headers())
    return session


class TwitchHelixClient:
    """Centralized, thread-safe Twitch Helix HTTP client with Retry & Rate-Limit control."""

    def __init__(
        self,
        max_workers: int = DEFAULT_MAX_WORKERS,
        rate_limit_buffer: int | None = None,
        timeout: int = DEFAULT_TIMEOUT,
    ) -> None:
        self.max_workers = max(1, max_workers)
        self.rate_limit_buffer = (
            rate_limit_buffer
            if rate_limit_buffer is not None
            else max(2, self.max_workers + 1)
        )
        self.timeout = timeout
        self._session = create_session(pool_maxsize=max(20, self.max_workers * 2))
        self._rate_lock = threading.Lock()
        self._cooldown_until: float = 0.0

    def close(self) -> None:
        self._session.close()

    def __enter__(self) -> TwitchHelixClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def _respect_cooldown(self) -> None:
        while True:
            with self._rate_lock:
                wait_for = self._cooldown_until - time.time()
            if wait_for <= 0:
                return
            time.sleep(min(wait_for, 1.0))

    def _update_rate_limit(
        self,
        headers: requests.structures.CaseInsensitiveDict,
        force_wait: bool = False,
    ) -> None:
        remaining_raw = headers.get("Ratelimit-Remaining")
        reset_raw = headers.get("Ratelimit-Reset")
        if reset_raw is None:
            return

        try:
            reset_ts = float(reset_raw)
            remaining = int(remaining_raw) if remaining_raw is not None else 999
        except ValueError:
            return

        if force_wait or remaining <= self.rate_limit_buffer:
            min_pause = 2.0 if force_wait else 0.5
            target_ts = max(reset_ts + 0.5, time.time() + min_pause)
            with self._rate_lock:
                if target_ts > self._cooldown_until:
                    self._cooldown_until = target_ts
                    sleep_sec = target_ts - time.time()
                    logger.warning(
                        "Twitch rate limit nearly reached (remaining=%s). Pausing %.1fs...",
                        remaining,
                        max(sleep_sec, 0.0),
                    )

    def get_json(
        self,
        url: str,
        params: dict[str, Any] | Sequence[tuple[str, Any]] | None = None,
        skip_statuses: Sequence[int] = (),
        max_attempts: int = 4,
    ) -> dict[str, Any] | None:
        """Perform a GET request with automatic 401 refresh, 429 pacing, and 5xx retries."""
        last_token_used: str | None = None

        for attempt in range(1, max_attempts + 1):
            self._respect_cooldown()

            current_headers = get_headers(force_refresh=False)
            last_token_used = current_headers["Authorization"]

            response = self._session.get(
                url,
                params=params,
                headers=current_headers,
                timeout=self.timeout,
            )

            if response.status_code == 401:
                logger.warning(
                    "Received HTTP 401; refreshing Twitch access token (attempt %d/%d).",
                    attempt,
                    max_attempts,
                )
                raw_stale = (
                    last_token_used.removeprefix("Bearer ").strip()
                    if last_token_used
                    else None
                )
                get_headers(force_refresh=True, stale_token=raw_stale)
                continue

            if response.status_code == 429:
                self._update_rate_limit(response.headers, force_wait=True)
                continue

            self._update_rate_limit(response.headers, force_wait=False)

            if response.status_code in skip_statuses:
                logger.warning(
                    "Skipping request to %s (params=%s) due to HTTP %d.",
                    url,
                    params,
                    response.status_code,
                )
                return None

            response.raise_for_status()
            return response.json()

        raise RuntimeError(f"Exceeded {max_attempts} attempts for GET {url}")

    def map_parallel(
        self,
        items: Iterable[T],
        worker_fn: Callable[[T], R],
        progress_every: int = 50,
        task_label: str = "items",
    ) -> list[R]:
        """Execute per-item API calls concurrently using the shared thread-safe session."""
        item_list = list(items)
        total = len(item_list)
        if total == 0:
            return []

        results: list[tuple[int, R]] = []
        completed = 0

        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            future_to_idx = {
                executor.submit(worker_fn, item): idx
                for idx, item in enumerate(item_list)
            }
            for future in as_completed(future_to_idx):
                idx = future_to_idx[future]
                res = future.result()
                results.append((idx, res))
                completed += 1
                if progress_every > 0 and (
                    completed % progress_every == 0 or completed == total
                ):
                    logger.info(
                        "Processed %d/%d %s (workers=%d)...",
                        completed,
                        total,
                        task_label,
                        self.max_workers,
                    )

        # Preserve deterministic input ordering
        results.sort(key=lambda pair: pair[0])
        return [res for _, res in results]


if __name__ == "__main__":
    setup_logger()
    get_headers()
    logger.info("Twitch authentication successful!")
