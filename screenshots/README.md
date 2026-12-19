# Ekran görüntüləri

Terminal görüntülərində `whoami`, `date` və ID (`M2026201208`) görünür. Airflow görüntülərində DAG adı `week5_M2026201208`-dir.

| Fayl | Nə göstərir |
|---|---|
| `01_incremental_proof.png` | `scripts/incremental_demo.sh 2026-11-14`: eyni `until` ilə 2 run (`COUNT` 1008→1008, 42→42), sonra `until=11-15` (+72 / +3, watermark irəli) |
| `02_pytest.png` | `pytest -v`: 21 test (keyfiyyət yoxlamaları, watermark pəncərəsi, `Retry-After`), hamısı keçir |
| `03_log_report.png` | `python -m src.log_report`: REPORT.md-dəki bütün rəqəmlər logdan və DuckDB-dən |
| `04_airflow_graph.png` | Qraf: extract → validate → transform → load (run 2026-11-14, hamısı success) |
| `05_airflow_runs.png` | Backfill 2026-11-01 … 11-14: 14 run, "Total success 14" |
| `06_airflow_validate_log.png` | `validate` task logu: 3 şəhər × 7 DQ yoxlaması, `VALIDATE_DONE` |

Airflow UI görüntüləri `airflow webserver` (yalnız 127.0.0.1) üzərindən headless Chrome ilə çəkilib.
Sarı "scheduler" xəbərdarlığı ona görədir ki, backfill CLI ilə edilib və scheduler lazım olmayıb.
