import random
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests

from src.config import HttpConfig
from src.log_setup import get_logger

log = get_logger()

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
TRANSIENT_ERRORS = (requests.Timeout, requests.ConnectionError)


class RetriesExhausted(RuntimeError):
    pass


def backoff_delay(attempt: int, cfg: HttpConfig) -> float:
    ceiling = min(cfg.max_delay_s, cfg.base_delay_s * 2 ** (attempt - 1))
    return random.uniform(0, ceiling)


def retry_after_seconds(response: requests.Response) -> float | None:
    value = response.headers.get("Retry-After")
    if value is None:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        retry_at = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds())


def wait_before_retry(attempt: int, cfg: HttpConfig, response: requests.Response | None) -> float:
    server_hint = retry_after_seconds(response) if response is not None else None
    if server_hint is not None:
        return min(cfg.max_delay_s, server_hint) + random.uniform(0, cfg.base_delay_s)
    return backoff_delay(attempt, cfg)


def get_json(session: requests.Session, url: str, params: dict, cfg: HttpConfig, label: str) -> dict:
    for attempt in range(1, cfg.max_retries + 2):
        response = None
        started = time.monotonic()
        try:
            response = session.get(url, params=params, timeout=cfg.timeout_s)
            reason = str(response.status_code)
            log.info(
                "REQUEST %s attempt=%d status=%d ms=%d",
                label, attempt, response.status_code, (time.monotonic() - started) * 1000,
            )
        except TRANSIENT_ERRORS as exc:
            reason = type(exc).__name__
            log.warning("REQUEST %s attempt=%d status=ERR error=%s", label, attempt, reason)

        if response is not None and response.status_code == 200:
            return response.json()
        if response is not None and response.status_code not in RETRYABLE_STATUS:
            log.error("FATAL %s status=%d body=%s", label, response.status_code, response.text[:200])
            response.raise_for_status()
        if attempt > cfg.max_retries:
            log.error("GIVE_UP %s attempts=%d last=%s", label, attempt, reason)
            raise RetriesExhausted(f"{label}: {attempt} attempts, last={reason}")

        wait_s = wait_before_retry(attempt, cfg, response)
        log.info("RETRY %s attempt=%d reason=%s wait_s=%.3f", label, attempt, reason, wait_s)
        time.sleep(wait_s)
    raise AssertionError("unreachable")
