import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src.config import AIR_FIELDS, QUARANTINE_DIR, SILVER_DIR, WEATHER_FIELDS
from src.extract import Window, bronze_path
from src.log_setup import get_logger
from src.warehouse import connect

log = get_logger()

MEASUREMENTS = WEATHER_FIELDS + AIR_FIELDS
KEY_COLUMNS = ["city", "ts"]
REQUIRED_COLUMNS = KEY_COLUMNS + ["day"] + MEASUREMENTS
HOURS_PER_DAY = 24
VALID_RANGES = {
    "temperature_2m": (-40.0, 50.0),
    "relative_humidity_2m": (0.0, 100.0),
    "precipitation": (0.0, 150.0),
    "wind_speed_10m": (0.0, 200.0),
    "pm2_5": (0.0, 1000.0),
    "pm10": (0.0, 2000.0),
    "nitrogen_dioxide": (0.0, 1000.0),
    "ozone": (0.0, 1000.0),
}
CRITICAL = "critical"
WARNING = "warning"


class DataQualityError(RuntimeError):
    pass


@dataclass(frozen=True)
class CheckResult:
    name: str
    severity: str
    failed_rows: int
    detail: str = ""

    @property
    def passed(self) -> bool:
        return self.failed_rows == 0


def read_bronze_source(source: str, city_slug: str, window: Window) -> pd.DataFrame:
    frames = []
    for day in window.days():
        hourly = json.loads(bronze_path(source, city_slug, day).read_text(encoding="utf-8"))["hourly"]
        frames.append(pd.DataFrame(hourly))
    return pd.concat(frames, ignore_index=True)


def build_hourly(city_slug: str, window: Window) -> pd.DataFrame:
    weather = read_bronze_source("weather", city_slug, window)
    air = read_bronze_source("air", city_slug, window)
    hourly = weather.merge(air, on="time", how="outer")
    hourly.insert(0, "city", city_slug)
    hourly["ts"] = pd.to_datetime(hourly.pop("time"), format="%Y-%m-%dT%H:%M")
    hourly["day"] = hourly["ts"].dt.date
    hourly[MEASUREMENTS] = hourly[MEASUREMENTS].astype("float64")
    return hourly[REQUIRED_COLUMNS]


def check_schema(df: pd.DataFrame) -> CheckResult:
    missing = [column for column in REQUIRED_COLUMNS if column not in df.columns]
    return CheckResult("schema", CRITICAL, len(missing), f"missing={missing}" if missing else "")


def check_keys_not_null(df: pd.DataFrame) -> CheckResult:
    bad = int(df[KEY_COLUMNS].isna().any(axis=1).sum())
    return CheckResult("keys_not_null", CRITICAL, bad)


def check_unique_keys(df: pd.DataFrame) -> CheckResult:
    bad = int(df.duplicated(subset=KEY_COLUMNS, keep=False).sum())
    return CheckResult("unique_city_ts", CRITICAL, bad)


def check_completeness(df: pd.DataFrame, window: Window) -> CheckResult:
    hours = df.groupby("day")["ts"].nunique().reindex(window.days(), fill_value=0)
    incomplete = hours[hours != HOURS_PER_DAY]
    missing_hours = int((HOURS_PER_DAY - incomplete).abs().sum())
    detail = ",".join(f"{day}:{count}h" for day, count in incomplete.items())
    return CheckResult("completeness_24h", CRITICAL, missing_hours, detail)


def measurement_nulls(df: pd.DataFrame) -> pd.Series:
    return df[MEASUREMENTS].isna().any(axis=1)


def out_of_range(df: pd.DataFrame) -> pd.Series:
    bad = pd.Series(False, index=df.index)
    for column, (low, high) in VALID_RANGES.items():
        bad |= df[column].notna() & ~df[column].between(low, high)
    return bad


def pm_inconsistent(df: pd.DataFrame) -> pd.Series:
    return df["pm2_5"].notna() & df["pm10"].notna() & (df["pm2_5"] > df["pm10"])


ROW_CHECKS = {
    "measurement_not_null": measurement_nulls,
    "valid_range": out_of_range,
    "pm25_le_pm10": pm_inconsistent,
}


def run_checks(df: pd.DataFrame, window: Window) -> tuple[pd.DataFrame, pd.DataFrame, list[CheckResult]]:
    schema = check_schema(df)
    if not schema.passed:
        return df.iloc[0:0], df.iloc[0:0], [schema]
    results = [schema, check_keys_not_null(df), check_unique_keys(df), check_completeness(df, window)]

    reasons = pd.Series("", index=df.index)
    for name, row_check in ROW_CHECKS.items():
        bad = row_check(df)
        results.append(CheckResult(name, WARNING, int(bad.sum())))
        reasons = reasons.where(~bad, reasons + name + ";")

    quarantined = df[reasons != ""].assign(dq_reason=reasons[reasons != ""].str.rstrip(";"))
    clean = df[reasons == ""]
    return clean, quarantined, results


def write_partitions(df: pd.DataFrame, base: Path, city_slug: str, window: Window) -> None:
    for day in window.days():
        path = base / f"city={city_slug}" / f"date={day.isoformat()}.parquet"
        part = df[df["day"] == day]
        if part.empty:
            path.unlink(missing_ok=True)
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        part.to_parquet(path, index=False)


def save_results(run_id: str, city_slug: str, window: Window, results: list[CheckResult]) -> None:
    checked_at = datetime.now(timezone.utc)
    rows = [
        (run_id, city_slug, window.start, window.end, r.name, r.severity, r.passed, r.failed_rows, r.detail, checked_at)
        for r in results
    ]
    with connect() as conn:
        conn.executemany("INSERT INTO dq_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)


def validate(plan: dict) -> dict:
    run_id = f"{plan['until']}__{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
    critical_failures = []
    for city_slug, raw_window in plan["windows"].items():
        window = Window.from_dict(raw_window)
        clean, quarantined, results = run_checks(build_hourly(city_slug, window), window)
        save_results(run_id, city_slug, window, results)
        for r in results:
            log.info(
                "DQ run_id=%s city=%s check=%s severity=%s status=%s failed_rows=%d detail=%s",
                run_id, city_slug, r.name, r.severity, "PASS" if r.passed else "FAIL", r.failed_rows, r.detail or "-",
            )
        city_failures = [f"{city_slug}:{r.name}" for r in results if r.severity == CRITICAL and not r.passed]
        critical_failures += city_failures
        if city_failures:
            continue
        write_partitions(clean, SILVER_DIR, city_slug, window)
        write_partitions(quarantined, QUARANTINE_DIR, city_slug, window)
        log.info(
            "VALIDATE_DONE city=%s window=%s..%s clean_rows=%d quarantined_rows=%d",
            city_slug, window.start, window.end, len(clean), len(quarantined),
        )
    if critical_failures:
        log.error("DQ_CRITICAL_FAILURE run_id=%s failures=%s", run_id, ",".join(critical_failures))
        raise DataQualityError(f"critical data quality checks failed: {critical_failures}")
    return {**plan, "run_id": run_id}
