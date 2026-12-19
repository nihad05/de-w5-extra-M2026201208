from pathlib import Path

import pandas as pd

from src.config import GOLD_DIR, SILVER_DIR, WHO_PM25_24H
from src.extract import Window
from src.log_setup import get_logger

log = get_logger()


def partition_paths(base: Path, city_slug: str, window: Window) -> list[Path]:
    paths = [base / f"city={city_slug}" / f"date={day.isoformat()}.parquet" for day in window.days()]
    return [path for path in paths if path.exists()]


def read_partitions(base: Path, city_slug: str, window: Window) -> pd.DataFrame:
    paths = partition_paths(base, city_slug, window)
    if not paths:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(path) for path in paths], ignore_index=True)


def to_gold(silver: pd.DataFrame) -> pd.DataFrame:
    gold = silver.groupby(["city", "day"], as_index=False).agg(
        valid_hours=("ts", "count"),
        avg_temp_c=("temperature_2m", "mean"),
        min_temp_c=("temperature_2m", "min"),
        max_temp_c=("temperature_2m", "max"),
        total_precip_mm=("precipitation", "sum"),
        avg_pm25=("pm2_5", "mean"),
        max_pm25=("pm2_5", "max"),
    )
    gold["who_pm25_exceeded"] = gold["avg_pm25"] > WHO_PM25_24H
    for column in ["avg_temp_c", "total_precip_mm", "avg_pm25"]:
        gold[column] = gold[column].round(2)
    return gold


def write_gold(gold: pd.DataFrame, city_slug: str, window: Window) -> None:
    for day in window.days():
        path = GOLD_DIR / f"city={city_slug}" / f"date={day.isoformat()}.parquet"
        part = gold[gold["day"] == day]
        if part.empty:
            path.unlink(missing_ok=True)
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        part.to_parquet(path, index=False)


def transform(plan: dict) -> dict:
    for city_slug, raw_window in plan["windows"].items():
        window = Window.from_dict(raw_window)
        silver = read_partitions(SILVER_DIR, city_slug, window)
        if silver.empty:
            log.warning("TRANSFORM_SKIP city=%s window=%s..%s no silver rows", city_slug, window.start, window.end)
            continue
        gold = to_gold(silver)
        write_gold(gold, city_slug, window)
        log.info(
            "TRANSFORM_DONE city=%s window=%s..%s silver_rows=%d gold_rows=%d who_exceeded_days=%d",
            city_slug, window.start, window.end, len(silver), len(gold), int(gold["who_pm25_exceeded"].sum()),
        )
    return plan
