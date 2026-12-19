#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
UNTIL="${1:-2026-11-14}"
NEXT=$(.venv/bin/python -c "import datetime as d; print(d.date.fromisoformat('$UNTIL') + d.timedelta(days=1))")
state() {
  .venv/bin/python - <<'PY'
import duckdb
from src.config import WAREHOUSE_DB
with duckdb.connect(str(WAREHOUSE_DB), read_only=True) as c:
    s, g, q = c.execute("SELECT (SELECT COUNT(*) FROM silver_hourly), (SELECT COUNT(*) FROM gold_city_daily), (SELECT COUNT(*) FROM quarantine)").fetchone()
    w = ", ".join(f"{city}={day}" for city, day in c.execute("SELECT city, last_day FROM etl_watermark ORDER BY city").fetchall())
    print(f"  COUNT(*) silver_hourly={s} gold_city_daily={g} quarantine={q}")
    print(f"  watermark: {w}")
PY
}
run() {
  echo
  echo "=== python -m src.pipeline --until $1 ==="
  .venv/bin/python -m src.pipeline --until "$1" | grep -E "PLAN|LOAD_DONE" | sed 's/^.* w5 //'
  state
}

echo "\$ whoami";  whoami
echo "\$ date";    date
echo "Tələbə ID: M2026201208   şəhərlər: Mingəçevir, Naxçıvan, Lənkəran"
echo
echo "Başlanğıc vəziyyət:"
state
run "$UNTIL"
run "$UNTIL"
run "$NEXT"
