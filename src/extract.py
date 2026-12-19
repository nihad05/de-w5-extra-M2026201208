import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

from src.config import BRONZE_DIR, CITIES, INITIAL_START, LOOKBACK_DAYS, SOURCES, TIMEZONE, City, HttpConfig
from src.http_client import get_json
from src.log_setup import get_logger
from src.warehouse import read_watermarks

log = get_logger()


@dataclass(frozen=True)
class Window:
    start: date
    end: date

    def days(self) -> list[date]:
        return [self.start + timedelta(days=offset) for offset in range((self.end - self.start).days + 1)]

    def to_dict(self) -> dict:
        return {"start": self.start.isoformat(), "end": self.end.isoformat()}

    @classmethod
    def from_dict(cls, raw: dict) -> "Window":
        return cls(date.fromisoformat(raw["start"]), date.fromisoformat(raw["end"]))


def plan_window(
    watermark: date | None,
    until: date,
    lookback_days: int = LOOKBACK_DAYS,
    initial_start: date = INITIAL_START,
) -> Window:
    if until < initial_start:
        raise ValueError(f"until={until} is before initial start {initial_start}")
    latest_allowed_start = until - timedelta(days=lookback_days - 1)
    start = initial_start if watermark is None else watermark - timedelta(days=lookback_days - 1)
    return Window(max(initial_start, min(start, latest_allowed_start)), until)


def bronze_path(source: str, city_slug: str, day: date) -> Path:
    return BRONZE_DIR / source / f"city={city_slug}" / f"date={day.isoformat()}.json"


def request_params(city: City, window: Window, fields: list[str]) -> dict:
    return {
        "latitude": city.latitude,
        "longitude": city.longitude,
        "start_date": window.start.isoformat(),
        "end_date": window.end.isoformat(),
        "hourly": ",".join(fields),
        "timezone": TIMEZONE,
    }


def split_by_day(payload: dict, fields: list[str]) -> dict[date, dict]:
    hourly = payload["hourly"]
    per_day: dict[date, dict] = defaultdict(lambda: {"time": [], **{field: [] for field in fields}})
    for index, timestamp in enumerate(hourly["time"]):
        bucket = per_day[date.fromisoformat(timestamp[:10])]
        bucket["time"].append(timestamp)
        for field in fields:
            bucket[field].append(hourly[field][index])
    return dict(per_day)


def write_json_atomic(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(path)


def extract_city(session: requests.Session, city: City, window: Window, cfg: HttpConfig) -> dict[str, int]:
    fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    rows: dict[str, int] = {}
    for source, (url, fields) in SOURCES.items():
        params = request_params(city, window, fields)
        label = f"source={source} city={city.slug} start={window.start} end={window.end}"
        payload = get_json(session, url, params, cfg, label)
        days = split_by_day(payload, fields)
        for day, hourly in days.items():
            write_json_atomic(
                bronze_path(source, city.slug, day),
                {
                    "source": source,
                    "city": city.name,
                    "city_slug": city.slug,
                    "day": day.isoformat(),
                    "fetched_at": fetched_at,
                    "request": {"url": url, "params": params},
                    "hourly_units": payload.get("hourly_units", {}),
                    "hourly": hourly,
                },
            )
        rows[source] = sum(len(hourly["time"]) for hourly in days.values())
    return rows


def extract_incremental(until: date, cfg: HttpConfig | None = None, lookback_days: int = LOOKBACK_DAYS) -> dict:
    cfg = cfg or HttpConfig()
    watermarks = read_watermarks()
    windows = {}
    with requests.Session() as session:
        for city in CITIES:
            watermark = watermarks.get(city.slug)
            window = plan_window(watermark, until, lookback_days)
            log.info(
                "PLAN city=%s watermark=%s until=%s lookback_days=%d window=%s..%s days=%d",
                city.slug, watermark, until, lookback_days, window.start, window.end, len(window.days()),
            )
            rows = extract_city(session, city, window, cfg)
            windows[city.slug] = window.to_dict()
            log.info(
                "EXTRACT_DONE city=%s start=%s end=%s days=%d weather_rows=%d air_rows=%d",
                city.slug, window.start, window.end, len(window.days()), rows["weather"], rows["air"],
            )
    return {"until": until.isoformat(), "windows": windows}
