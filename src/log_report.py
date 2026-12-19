import re
from collections import Counter
from datetime import date

from src.config import CITIES, INITIAL_START, LOG_FILE
from src.warehouse import connect

REQUEST_RE = re.compile(r"REQUEST source=(\S+) .* status=(\S+)(?: ms=(\d+))?")
RETRY_RE = re.compile(r"RETRY .* reason=(\S+) wait_s=([\d.]+)")
PLAN_RE = re.compile(r"PLAN city=(\S+) watermark=(\S+) until=(\S+) .* days=(\d+)")
DQ_RE = re.compile(r"DQ run_id=\S+ city=\S+ check=(\S+) severity=(\S+) status=(\S+) failed_rows=(\d+)")
VALIDATE_RE = re.compile(r"VALIDATE_DONE .* clean_rows=(\d+) quarantined_rows=(\d+)")

GOLD_QUERIES = {
    "WHO PM2.5 24h həddini aşan günlər (şəhər üzrə)": """
        SELECT city, COUNT(*) FILTER (WHERE who_pm25_exceeded) AS exceeded_days, COUNT(*) AS days,
               ROUND(MAX(avg_pm25), 2) AS worst_daily_avg_pm25
        FROM gold_city_daily GROUP BY city ORDER BY exceeded_days DESC, worst_daily_avg_pm25 DESC""",
    "Ən çirkli gün (orta PM2.5)": """
        SELECT city, day, avg_pm25, max_pm25 FROM gold_city_daily ORDER BY avg_pm25 DESC LIMIT 1""",
    "Ən isti gün (maks. temperatur)": """
        SELECT city, day, max_temp_c, avg_temp_c FROM gold_city_daily ORDER BY max_temp_c DESC LIMIT 1""",
    "Ən soyuq gün (min. temperatur)": """
        SELECT city, day, min_temp_c, avg_temp_c FROM gold_city_daily ORDER BY min_temp_c ASC LIMIT 1""",
    "Ən yağışlı gün": """
        SELECT city, day, total_precip_mm FROM gold_city_daily ORDER BY total_precip_mm DESC LIMIT 1""",
    "Cədvəl sayları": """
        SELECT (SELECT COUNT(*) FROM silver_hourly) AS silver_hourly,
               (SELECT COUNT(*) FROM gold_city_daily) AS gold_city_daily,
               (SELECT COUNT(*) FROM quarantine) AS quarantine,
               (SELECT COUNT(*) FROM dq_results) AS dq_results""",
    "Watermark": "SELECT city, last_day, updated_at FROM etl_watermark ORDER BY city",
}


def log_stats() -> dict:
    statuses: Counter[str] = Counter()
    latencies: list[int] = []
    retry_reasons: Counter[str] = Counter()
    longest_wait = (0.0, "")
    planned_days = full_reload_days = 0
    dq: Counter[tuple[str, str]] = Counter()
    clean_rows = quarantined_rows = 0
    lines = LOG_FILE.read_text(encoding="utf-8").splitlines()
    for line in lines:
        if match := REQUEST_RE.search(line):
            statuses[match.group(2)] += 1
            if match.group(3):
                latencies.append(int(match.group(3)))
        elif match := RETRY_RE.search(line):
            retry_reasons[match.group(1)] += 1
            if float(match.group(2)) > longest_wait[0]:
                longest_wait = (float(match.group(2)), line)
        elif match := PLAN_RE.search(line):
            planned_days += int(match.group(4))
            full_reload_days += (date.fromisoformat(match.group(3)) - INITIAL_START).days + 1
        elif match := DQ_RE.search(line):
            dq[(match.group(1), match.group(3))] += 1
        elif match := VALIDATE_RE.search(line):
            clean_rows += int(match.group(1))
            quarantined_rows += int(match.group(2))
    return {
        "runs": sum(1 for line in lines if "PLAN city=" in line) // len(CITIES),
        "statuses": statuses,
        "latencies": latencies,
        "retry_reasons": retry_reasons,
        "longest_wait": longest_wait,
        "give_ups": sum(1 for line in lines if "GIVE_UP" in line),
        "planned_days": planned_days,
        "full_reload_days": full_reload_days,
        "dq": dq,
        "clean_rows": clean_rows,
        "quarantined_rows": quarantined_rows,
    }


def main() -> None:
    s = log_stats()
    print(f"log file            : {LOG_FILE}")
    print(f"pipeline runs       : {s['runs']}")
    print(f"total requests      : {sum(s['statuses'].values())}  {dict(sorted(s['statuses'].items()))}")
    if s["latencies"]:
        lat = sorted(s["latencies"])
        print(f"latency ms          : median={lat[len(lat) // 2]} max={lat[-1]}")
    print(f"total retries       : {sum(s['retry_reasons'].values())}  {dict(s['retry_reasons'])}")
    print(f"gave up             : {s['give_ups']}")
    print(f"longest wait        : {s['longest_wait'][0]:.3f}s  {s['longest_wait'][1][:120]}")
    saved = 1 - s["planned_days"] / s["full_reload_days"] if s["full_reload_days"] else 0
    print(
        f"city-days fetched   : {s['planned_days']} incremental vs {s['full_reload_days']} full reload "
        f"({saved:.0%} less)"
    )
    print(f"validated rows      : clean={s['clean_rows']} quarantined={s['quarantined_rows']}")
    print("dq checks (check, status) -> count:")
    for (check, status), count in sorted(s["dq"].items()):
        print(f"  {check:<22} {status:<5} {count}")
    with connect(read_only=True) as conn:
        for title, sql in GOLD_QUERIES.items():
            print(f"\n{title}:")
            print(conn.execute(sql).df().to_string(index=False))


if __name__ == "__main__":
    main()
