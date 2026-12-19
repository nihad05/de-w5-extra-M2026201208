import sys
from datetime import date, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.config import STUDENT_ID


@dag(
    dag_id=f"week5_{STUDENT_ID}",
    description="Open-Meteo weather + air quality -> incremental watermark -> DQ checks -> DuckDB upsert",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": STUDENT_ID,
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=5),
    },
    tags=["week5", "de", "open-meteo"],
)
def week5_pipeline():
    @task
    def extract(ds: str | None = None) -> dict:
        from src.extract import extract_incremental

        return extract_incremental(date.fromisoformat(ds))

    @task(retries=0)
    def validate(plan: dict) -> dict:
        from src.quality import validate as run_validate

        return run_validate(plan)

    @task
    def transform(plan: dict) -> dict:
        from src.transform import transform as run_transform

        return run_transform(plan)

    @task
    def load(plan: dict) -> dict:
        from src.load import load as run_load

        return run_load(plan)

    load(transform(validate(extract())))


week5_pipeline()
