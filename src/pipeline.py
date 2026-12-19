import argparse
import dataclasses
from datetime import date, timedelta

from src.config import CITIES, LOOKBACK_DAYS, SEED, STUDENT_ID, HttpConfig
from src.extract import extract_incremental
from src.load import load
from src.log_setup import get_logger
from src.quality import validate
from src.transform import transform


def run(until: date, cfg: HttpConfig, lookback_days: int = LOOKBACK_DAYS) -> dict:
    plan = extract_incremental(until, cfg, lookback_days)
    return load(transform(validate(plan)))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=f"Week 5 incremental pipeline for student {STUDENT_ID}")
    parser.add_argument("--until", type=date.fromisoformat, default=date.today() - timedelta(days=1))
    parser.add_argument("--lookback-days", type=int, default=LOOKBACK_DAYS)
    parser.add_argument("--max-retries", type=int)
    parser.add_argument("--timeout", type=float)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    overrides = {"max_retries": args.max_retries, "timeout_s": args.timeout}
    cfg = dataclasses.replace(HttpConfig(), **{k: v for k, v in overrides.items() if v is not None})
    log = get_logger(console=True)
    log.info(
        "RUN_START student=%s seed=%d cities=%s until=%s lookback_days=%d max_retries=%d timeout_s=%.0f",
        STUDENT_ID, SEED, ",".join(c.slug for c in CITIES), args.until, args.lookback_days, cfg.max_retries, cfg.timeout_s,
    )
    result = run(args.until, cfg, args.lookback_days)
    log.info("RUN_END until=%s counts=%s", args.until, result["counts"])


if __name__ == "__main__":
    main()
