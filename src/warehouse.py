from datetime import date

import duckdb

from src.config import WAREHOUSE_DB

DDL = [
    """
    CREATE TABLE IF NOT EXISTS etl_watermark (
        city TEXT PRIMARY KEY,
        last_day DATE NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS silver_hourly (
        city TEXT NOT NULL,
        ts TIMESTAMP NOT NULL,
        day DATE NOT NULL,
        temperature_2m DOUBLE,
        relative_humidity_2m DOUBLE,
        precipitation DOUBLE,
        wind_speed_10m DOUBLE,
        pm2_5 DOUBLE,
        pm10 DOUBLE,
        nitrogen_dioxide DOUBLE,
        ozone DOUBLE,
        PRIMARY KEY (city, ts)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS gold_city_daily (
        city TEXT NOT NULL,
        day DATE NOT NULL,
        valid_hours INTEGER NOT NULL,
        avg_temp_c DOUBLE,
        min_temp_c DOUBLE,
        max_temp_c DOUBLE,
        total_precip_mm DOUBLE,
        avg_pm25 DOUBLE,
        max_pm25 DOUBLE,
        who_pm25_exceeded BOOLEAN,
        loaded_at TIMESTAMPTZ NOT NULL,
        PRIMARY KEY (city, day)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS quarantine (
        city TEXT NOT NULL,
        ts TIMESTAMP NOT NULL,
        day DATE NOT NULL,
        dq_reason TEXT NOT NULL,
        payload JSON NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dq_results (
        run_id TEXT NOT NULL,
        city TEXT NOT NULL,
        window_start DATE NOT NULL,
        window_end DATE NOT NULL,
        check_name TEXT NOT NULL,
        severity TEXT NOT NULL,
        passed BOOLEAN NOT NULL,
        failed_rows INTEGER NOT NULL,
        detail TEXT,
        checked_at TIMESTAMPTZ NOT NULL
    )
    """,
]


def connect(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    WAREHOUSE_DB.parent.mkdir(parents=True, exist_ok=True)
    if read_only and not WAREHOUSE_DB.exists():
        read_only = False
    conn = duckdb.connect(str(WAREHOUSE_DB), read_only=read_only)
    if not read_only:
        for statement in DDL:
            conn.execute(statement)
    return conn


def read_watermarks() -> dict[str, date]:
    with connect(read_only=True) as conn:
        tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}
        if "etl_watermark" not in tables:
            return {}
        return dict(conn.execute("SELECT city, last_day FROM etl_watermark").fetchall())
