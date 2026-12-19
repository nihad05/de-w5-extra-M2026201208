from datetime import date, datetime, timedelta, timezone
from email.utils import format_datetime

import pytest
import requests

from src.extract import Window, plan_window, split_by_day
from src.http_client import retry_after_seconds

INITIAL = date(2026, 11, 1)


def d(value: str) -> date:
    return date.fromisoformat(value)


def test_first_run_starts_from_initial_date():
    assert plan_window(None, d("2026-11-03"), 2, INITIAL) == Window(INITIAL, d("2026-11-03"))


def test_next_day_reloads_lookback_plus_new_day():
    assert plan_window(d("2026-11-05"), d("2026-11-06"), 2, INITIAL) == Window(d("2026-11-04"), d("2026-11-06"))


def test_same_day_rerun_only_reloads_lookback():
    assert plan_window(d("2026-11-06"), d("2026-11-06"), 2, INITIAL) == Window(d("2026-11-05"), d("2026-11-06"))


def test_rerun_of_older_day_does_not_reload_future():
    assert plan_window(d("2026-11-10"), d("2026-11-03"), 2, INITIAL) == Window(d("2026-11-02"), d("2026-11-03"))


def test_window_never_starts_before_initial_date():
    assert plan_window(d("2026-11-01"), d("2026-11-01"), 3, INITIAL) == Window(INITIAL, INITIAL)


def test_until_before_initial_date_is_rejected():
    with pytest.raises(ValueError):
        plan_window(None, d("2026-10-31"), 2, INITIAL)


def test_split_by_day_groups_hours():
    payload = {
        "hourly": {
            "time": ["2026-11-01T22:00", "2026-11-01T23:00", "2026-11-02T00:00"],
            "pm2_5": [1.0, 2.0, 3.0],
        }
    }
    days = split_by_day(payload, ["pm2_5"])
    assert days[d("2026-11-01")]["pm2_5"] == [1.0, 2.0]
    assert days[d("2026-11-02")]["time"] == ["2026-11-02T00:00"]


def response_with(header: str | None) -> requests.Response:
    response = requests.Response()
    response.status_code = 429
    if header is not None:
        response.headers["Retry-After"] = header
    return response


def test_retry_after_in_seconds():
    assert retry_after_seconds(response_with("7")) == 7.0


def test_retry_after_as_http_date():
    retry_at = datetime.now(timezone.utc) + timedelta(seconds=30)
    assert 25 <= retry_after_seconds(response_with(format_datetime(retry_at, usegmt=True))) <= 30


def test_missing_or_garbage_retry_after():
    assert retry_after_seconds(response_with(None)) is None
    assert retry_after_seconds(response_with("soon")) is None
