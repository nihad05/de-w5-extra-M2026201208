# REPORT.md — Həftə 5: İnkremental yükləmə və data keyfiyyəti

**Tələbə ID:** M2026201208 · **Qrup:** M656a · **DAG:** `week5_M2026201208`
**Data:** Open-Meteo Historical Weather + Air Quality (pulsuz, açarsız) · **Şəhərlər (ID ilə seçilib):** Mingəçevir, Naxçıvan, Lənkəran

Tapşırığın mətni: [`TASK.md`](TASK.md). Bütün rəqəmlər [`logs/pipeline.log`](logs/pipeline.log)-dan və DuckDB-dən götürülüb.
Onları yenidən hesablamaq üçün: `.venv/bin/python -m src.log_report` (çıxış: [`docs/log_report.txt`](docs/log_report.txt), [ekran](screenshots/03_log_report.png)).

## 1. Log statistikası

Log 17 pipeline run-ını əhatə edir: Airflow backfill (2026-11-01 … 11-14, 14 run) + inkrementallıq demosu (3 run).

| Göstərici | Dəyər |
|---|---|
| HTTP sorğu | **102** (17 run × 3 şəhər × 2 mənbə), hamısı `200` |
| Retry / təslim olma | **0 / 0**: real API bu dövrdə xəta vermədi (Həftə 4-dəki mock-un əksinə) |
| Sorğu müddəti | median **188 ms**, maks. **1346 ms**; inkişaf zamanı bir sorğu 13.6 s çəkdi, ona görə timeout 20 s-dir |
| Endirilən şəhər-gün | **138** inkremental vs **444** tam yükləmə olsaydı → **69% az** |
| Yoxlanan sətir | 3312 təmiz, **0 karantin** |
| DQ yoxlaması | 7 yoxlama × 3 şəhər × 17 run = **357 nəticə, hamısı PASS** |

**Dürüst qeyd:** Open-Meteo-nun noyabr datası təmizdir, ona görə real run-larda heç bir yoxlama işə düşmədi.
Hər yoxlamanın pis datanı həqiqətən tutduğunu süni data ilə 21 unit test sübut edir ([`docs/pytest.txt`](docs/pytest.txt), [ekran](screenshots/02_pytest.png)):
dublikat saat, itmiş saatlar, `NULL`, 75 °C, 130% rütubət, mənfi PM2.5, PM2.5 > PM10, bir sətirdə bir neçə problem.

## 2. İnkrementallıq sübutu

Tam çıxış: [`docs/incremental_proof.txt`](docs/incremental_proof.txt) (`scripts/incremental_demo.sh 2026-11-14`), ekran: [`screenshots/01_incremental_proof.png`](screenshots/01_incremental_proof.png).

| Addım | Pəncərə (hər şəhər) | silver | gold | watermark |
|---|---|---|---|---|
| Backfill-dən sonra | — | 1008 | 42 | 2026-11-14 |
| `--until 2026-11-14` (1-ci dəfə) | 11-13..11-14 (yalnız lookback) | 1008 → **1008** | 42 → **42** | 2026-11-14 |
| `--until 2026-11-14` (2-ci dəfə) | 11-13..11-14 | 1008 → **1008** | 42 → **42** | 2026-11-14 |
| `--until 2026-11-15` | 11-13..11-15 (lookback + yeni gün) | 1008 → **1080** (+72) | 42 → **45** (+3) | **2026-11-15** |

- Təkrar run sayları dəyişmir (idempotent), yeni gün dəqiq 3 şəhər × 24 saat = 72 sətir əlavə edir.
- Backfill zamanı hər run yalnız 1–3 gün endirdi (`PLAN … days=` sətirləri), 1-dən 14-ə qədər artan tam tarixçəni yox.

## 3. Airflow

- DAG: [`dags/week5_M2026201208.py`](dags/week5_M2026201208.py) — TaskFlow API, `extract >> validate >> transform >> load`,
  `ds` → `until`, `retries=2` (eksponensial), `validate` üçün `retries=0`, `max_active_runs=1`.
- `airflow dags test week5_M2026201208 2026-11-03` → [`docs/airflow_dags_test.txt`](docs/airflow_dags_test.txt).
- Backfill `2026-11-01 … 2026-11-14` → **14 run, hamısı `success`**, hər run ≈ 30 s:
  [`docs/airflow_runs.txt`](docs/airflow_runs.txt), [`docs/airflow_backfill.txt`](docs/airflow_backfill.txt).
- Ekranlar: [qraf](screenshots/04_airflow_graph.png), [14 uğurlu run](screenshots/05_airflow_runs.png),
  [validate task logu, bütün DQ sətirləri ilə](screenshots/06_airflow_validate_log.png).
  Extract task logu (mətn): [`docs/airflow_task_log_extract_2026-11-14.txt`](docs/airflow_task_log_extract_2026-11-14.txt).

## 4. Gold nəticələri (2026-11-01 … 11-15)

Tam cədvəl: [`docs/gold_table.txt`](docs/gold_table.txt) (45 sətir = 3 şəhər × 15 gün).

**ÜST-nin 24 saatlıq PM2.5 həddini (15 µg/m³) aşan günlər:**

| Şəhər | Aşan gün | Gün sayı | Ən pis günlük orta PM2.5 |
|---|---|---|---|
| **Lənkəran** | **3** | 15 | **23.39** (2026-11-03) |
| Mingəçevir | 1 | 15 | 19.53 |
| Naxçıvan | 0 | 15 | 11.45 |

| Rekord | Şəhər | Gün | Dəyər |
|---|---|---|---|
| Ən çirkli gün (orta PM2.5) | Lənkəran | 2026-11-03 | 23.39 µg/m³ (maks. 31.4) |
| Ən isti gün | Mingəçevir | 2026-11-15 | maks. 22.2 °C |
| Ən soyuq gün | Naxçıvan | 2026-11-12 | min. −1.3 °C |
| Ən yağışlı gün | Naxçıvan | 2026-11-08 | 20.2 mm |

Şəhər üzrə 15 günlük orta göstəricilər:

| Şəhər | Orta temp. | Cəmi yağıntı | Orta PM2.5 | Orta rütubət |
|---|---|---|---|---|
| Lənkəran | 14.27 °C | 47.6 mm | 10.50 | 75.4% |
| Mingəçevir | 13.04 °C | 30.2 mm | 7.59 | 75.2% |
| Naxçıvan | 8.99 °C | 37.6 mm | 7.52 | 68.9% |

Müşahidə: Naxçıvan (dağlıq, kontinental iqlim) ən soyuq və ən az rütubətli şəhərdir, orta PM2.5 də ən aşağıdır.
Xəzər sahilindəki Lənkəran ən isti, ən yağışlı və ən rütubətlidir, amma PM2.5 həddini də ən çox o aşır.

## 5. Müdafiə üçün: parametr dəyişəndə nə olur?

| Dəyişiklik | Nəticə |
|---|---|
| `--lookback-days 5` | Hər run 5 gün yenidən endirir; `COUNT` yenə dəyişmir (upsert), sorğu ölçüsü böyüyür |
| `--lookback-days 1` | Yalnız `until` günü; arxivin gec düzəlişləri tutulmur |
| `--until 2026-11-03` (watermark 11-15 ikən) | Pəncərə 11-02..11-03; gələcək günlər yenidən endirilmir, watermark 11-15-də qalır (`greatest`) |
| `W5_INITIAL_START=2026-10-25` + boş baza | İlk run 10-25-dən başlayır |
| `--max-retries 0` | Real API stabil olduğu üçün adətən dəyişiklik yoxdur; xəta olsa task `up_for_retry` olur (Airflow `retries=2`) |
| Pis data (testlər) | `critical` → `DataQualityError`, task `failed`, silver yazılmır; `warning` → sətir `quarantine` cədvəlinə |

## 6. Öyrəndiklərim

- **DuckDB-nin "over-eager constraint checking"-i:** eyni tranzaksiyada eyni açarı silib yenidən insert etmək olmur.
  İlk load versiyası eyni günün 2-ci run-unda çökdü. Bunu 5 sətirlik testlə təsdiqlədim və "köhnəni sil + upsert"ə keçdim (DECISIONS Q3).
- **Real API ilə mock-un fərqi:** mock 23% xəta verirdi, Open-Meteo isə 0%. Real API-də problem xəta deyil, yavaşlıq
  (13.6 s) və sonradan düzəlişlərdir: buna görə timeout və lookback.
- **Data keyfiyyəti "hamısı PASS" olanda da lazımdır:** yoxlamaların işlədiyini testlər sübut edir; real datada nə vaxtsa sensor sıradan çıxsa,
  pipeline səssizcə səhv nəticə yükləmək əvəzinə dayanacaq və ya karantinə salacaq.
