import json
from datetime import datetime, timezone

import duckdb
import pandas as pd

from src.config import GOLD_DIR, QUARANTINE_DIR, SILVER_DIR
from src.extract import Window
from src.log_setup import get_logger
from src.quality import MEASUREMENTS
from src.transform import read_partitions
from src.warehouse import connect

log = get_logger()

SILVER_COLUMNS = ["city", "ts", "day", *MEASUREMENTS]
GOLD_COLUMNS = [
    "city", "day", "valid_hours", "avg_temp_c", "min_temp_c", "max_temp_c",
    "total_precip_mm", "avg_pm25", "max_pm25", "who_pm25_exceeded", "loaded_at",
]
WATERMARK_UPSERT = """
INSERT INTO etl_watermark (city, last_day, updated_at) VALUES (?, ?, ?)
ON CONFLICT (city) DO UPDATE SET
    last_day = greatest(etl_watermark.last_day, excluded.last_day),
    updated_at = excluded.updated_at
"""
IN_WINDOW = "city = ? AND day BETWEEN ? AND ?"


def count(conn: duckdb.DuckDBPyConnection, table: str) -> int:
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def upsert_sql(table: str, columns: list[str], keys: list[str]) -> str:
    updates = ", ".join(f"{c} = excluded.{c}" for c in columns if c not in keys)
    return (
        f"INSERT INTO {table} ({', '.join(columns)}) SELECT {', '.join(columns)} FROM window_df "
        f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET {updates}"
    )


def sync_window(conn, table: str, df: pd.DataFrame, columns: list[str], keys: list[str], window_key: tuple) -> None:
    if df.empty:
        conn.execute(f"DELETE FROM {table} WHERE {IN_WINDOW}", window_key)
        return
    conn.register("window_df", df[columns])
    stale_key = keys[-1]
    conn.execute(
        f"DELETE FROM {table} WHERE {IN_WINDOW} AND {stale_key} NOT IN (SELECT {stale_key} FROM window_df)",
        window_key,
    )
    conn.execute(upsert_sql(table, columns, keys))
    conn.unregister("window_df")


def replace_window(conn, table: str, df: pd.DataFrame, columns: list[str], window_key: tuple) -> None:
    conn.execute(f"DELETE FROM {table} WHERE {IN_WINDOW}", window_key)
    if df.empty:
        return
    conn.register("window_df", df[columns])
    conn.execute(f"INSERT INTO {table} ({', '.join(columns)}) SELECT {', '.join(columns)} FROM window_df")
    conn.unregister("window_df")


def quarantine_rows(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    payload = df[MEASUREMENTS].apply(lambda row: json.dumps(row.where(row.notna(), None).to_dict()), axis=1)
    return df[["city", "ts", "day", "dq_reason"]].assign(payload=payload)


def load_city(conn, city_slug: str, window: Window, now: datetime) -> dict[str, int]:
    key = (city_slug, window.start, window.end)
    silver = read_partitions(SILVER_DIR, city_slug, window)
    gold = read_partitions(GOLD_DIR, city_slug, window)
    quarantined = quarantine_rows(read_partitions(QUARANTINE_DIR, city_slug, window))

    sync_window(conn, "silver_hourly", silver, SILVER_COLUMNS, ["city", "ts"], key)
    sync_window(conn, "gold_city_daily", gold.assign(loaded_at=now), GOLD_COLUMNS, ["city", "day"], key)
    replace_window(conn, "quarantine", quarantined, ["city", "ts", "day", "dq_reason", "payload"], key)
    conn.execute(WATERMARK_UPSERT, (city_slug, window.end, now))
    return {"silver": len(silver), "gold": len(gold), "quarantine": len(quarantined)}


def load(plan: dict) -> dict:
    now = datetime.now(timezone.utc)
    with connect() as conn:
        before = {table: count(conn, table) for table in ("silver_hourly", "gold_city_daily", "quarantine")}
        conn.execute("BEGIN TRANSACTION")
        try:
            loaded = {
                city_slug: load_city(conn, city_slug, Window.from_dict(raw_window), now)
                for city_slug, raw_window in plan["windows"].items()
            }
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        after = {table: count(conn, table) for table in before}
        watermarks = dict(conn.execute("SELECT city, last_day FROM etl_watermark ORDER BY city").fetchall())

    for city_slug, rows in loaded.items():
        log.info(
            "LOAD_CITY city=%s silver_rows=%d gold_rows=%d quarantine_rows=%d watermark=%s",
            city_slug, rows["silver"], rows["gold"], rows["quarantine"], watermarks.get(city_slug),
        )
    log.info(
        "LOAD_DONE until=%s silver_count %d->%d gold_count %d->%d quarantine_count %d->%d",
        plan["until"], before["silver_hourly"], after["silver_hourly"],
        before["gold_city_daily"], after["gold_city_daily"], before["quarantine"], after["quarantine"],
    )
    return {**plan, "counts": after}
