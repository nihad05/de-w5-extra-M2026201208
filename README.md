# de-w5-M2026201208 — İnkremental yükləmə və data keyfiyyəti

Python ilə Data Mühəndisliyi · Həftə 5 (öz layihəm, bax [`TASK.md`](TASK.md)) · Tələbə ID: **M2026201208** · Qrup: M656a

Data: **Open-Meteo** Historical Weather + Air Quality API, pulsuz və açarsız.
Şəhərlər ID ilə seçilir (`random.Random(2026201208).sample`): **Mingəçevir, Naxçıvan, Lənkəran**.

```
Open-Meteo API (weather + air)
   │  extract: etl_watermark → pəncərə [watermark − lookback + 1 … until], retry/backoff/Retry-After
   ▼
data/bronze/<weather|air>/city=<şəhər>/date=<gün>.json
   │  validate: 4 critical + 3 warning yoxlama → dq_results; pis sətirlər → quarantine
   ▼
data/silver/city=<şəhər>/date=<gün>.parquet         data/quarantine/…
   │  transform: şəhər × gün aqreqatları, ÜST PM2.5 24h həddi (15 µg/m³)
   ▼
data/gold/city=<şəhər>/date=<gün>.parquet
   │  load: bir DuckDB tranzaksiyası — köhnəni sil + ON CONFLICT upsert, watermark = greatest(köhnə, until)
   ▼
data/warehouse.duckdb: silver_hourly, gold_city_daily, quarantine, dq_results, etl_watermark
```

## Struktur

| Yol | Məzmun |
|---|---|
| `src/config.py` | ID, şəhərlər, API sahələri, yollar, retry parametrləri |
| `src/http_client.py` | Retry, eksponensial backoff + jitter, `Retry-After` |
| `src/extract.py` | Watermark pəncərəsi (`plan_window`), günlərə bölünmüş bronze |
| `src/quality.py` | 7 keyfiyyət yoxlaması, karantin, `dq_results` |
| `src/transform.py` | Gold aqreqatları |
| `src/load.py` | DuckDB tranzaksiyası, upsert, watermark |
| `src/warehouse.py` | DuckDB sxemi |
| `src/pipeline.py` | CLI |
| `src/log_report.py` | REPORT.md üçün statistika (log + DuckDB) |
| `dags/week5_M2026201208.py` | Airflow TaskFlow DAG |
| `tests/` | 21 `pytest` testi |
| `scripts/incremental_demo.sh` | İnkrementallıq sübutu |

## İşə salma

```bash
uv venv --python 3.12 .venv
VIRTUAL_ENV=.venv uv pip install -r requirements.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
VIRTUAL_ENV=.venv uv pip install "setproctitle==1.2.3"     # yalnız macOS, bax aşağıda

.venv/bin/python -m pytest -v
.venv/bin/python -m src.pipeline --until 2026-11-14
.venv/bin/python -m src.pipeline --until 2026-11-14 --lookback-days 5
scripts/incremental_demo.sh 2026-11-14
.venv/bin/python -m src.log_report
```

### Airflow

```bash
source airflow_env.sh
airflow db migrate
airflow dags test week5_M2026201208 2026-11-03
airflow dags backfill week5_M2026201208 -s 2026-11-01 -e 2026-11-14
```

> macOS: `setproctitle>=1.3` fork edilən task prosesində asılıb qalır (Həftə 4-də tapdım) → `setproctitle==1.2.3`.

Parametrlər mühit dəyişənləri ilə də dəyişir: `W5_LOOKBACK_DAYS`, `W5_INITIAL_START`, `W5_MAX_RETRIES`, `W5_TIMEOUT_S`.
