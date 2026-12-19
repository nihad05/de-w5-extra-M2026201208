# Həftə 5 — Fərdi layihə: İnkremental yükləmə və data keyfiyyəti

> **Qeyd.** Bu, kursun rəsmi Həftə 5 tapşırığı deyil. Həftə 1–4-ün davamı kimi **özüm dizayn etdiyim layihədir**.
> Strukturu (fərdi ID, loglar sübut kimi, DECISIONS/REPORT/AI_USAGE, Airflow DAG) əvvəlki həftələrin qaydalarına uyğundur.

**Tələbə ID:** M2026201208 · **Qrup:** M656a · **DAG:** `week5_M2026201208`

## Məqsəd

Həftə 4-də etibarsız mock API-dən idempotent pipeline qurdum. Real layihələrdə növbəti iki problem çıxır:

1. **Hər dəfə bütün tarixçəni yenidən yükləmək baha başa gəlir** → **inkremental yükləmə** (watermark).
2. **Real API-nin datası "təmiz" gəlmir**: boşluqlar, fiziki mənasız dəyərlər, gecikən düzəlişlər → **data keyfiyyəti yoxlamaları** və **karantin**.

## Data mənbəyi — pulsuz, açarsız, açıq API

| API | Endpoint | Sahələr |
|---|---|---|
| Open-Meteo Historical Weather | `https://archive-api.open-meteo.com/v1/archive` | `temperature_2m`, `relative_humidity_2m`, `precipitation`, `wind_speed_10m` |
| Open-Meteo Air Quality | `https://air-quality-api.open-meteo.com/v1/air-quality` | `pm2_5`, `pm10`, `nitrogen_dioxide`, `ozone` |

Lisenziya: CC BY 4.0, qeyri-kommersiya istifadə üçün açar tələb olunmur.

**Fərdiləşdirmə:** şəhərlər tələbə ID-si ilə seçilir: `random.Random(2026201208).sample(10 şəhər, 3)` →
**Mingəçevir, Naxçıvan, Lənkəran**. Başqa ID başqa şəhərlər və başqa nəticələr verir.

## Tapşırıqlar

1. **Extract (inkremental).** Hər şəhər üçün `etl_watermark` cədvəlindən son yüklənmiş günü oxu və yalnız
   `watermark − lookback + 1 … until` pəncərəsini endir. İlk run `2026-11-01`-dən başlayır. Retry/backoff/`Retry-After` Həftə 4-dəki kimidir.
   Xam cavablar: `bronze/<mənbə>/city=<şəhər>/date=<gün>.json`.
2. **Data keyfiyyəti.** Ən azı 6 yoxlama: sxem, açarların `NULL` olmaması, `(city, ts)` unikallığı,
   fiziki diapazonlar, hər gün üçün 24 saat tamlığı, `pm2_5 ≤ pm10` uyğunluğu. Hər yoxlamanın ciddiliyi var:
   `critical` yoxlama uğursuz olarsa pipeline dayanır; `warning` yoxlamada pis sətirlər karantinə gedir, qalanı davam edir.
   Nəticələr `dq_results` cədvəlinə yazılır.
3. **Transform.** Silver: hava + hava keyfiyyəti saatlıq birləşməsi (Parquet, düzgün tiplər).
   Gold: hər şəhər və gün üçün orta/min/maks temperatur, cəmi yağıntı, orta/maks PM2.5 və
   **ÜST-nin (WHO) 24 saatlıq PM2.5 həddini (15 µg/m³) aşma** bayrağı.
4. **Load.** DuckDB, `(city, ts)` və `(city, day)` açarları ilə upsert. Data və watermark eyni tranzaksiyada yenilənir.
5. **İnkrementallıq sübutu.** (a) Eyni `until` ilə iki run: ikinci run yalnız lookback pəncərəsini endirir, `COUNT(*)` dəyişmir.
   (b) `until`-i bir gün irəli çəkmək yalnız yeni günü (və lookback-i) endirir.
6. **Airflow.** `week5_M2026201208` DAG-ı: `extract → validate → transform → load`, `{{ ds }}`, `retries`.
   `2026-11-01 … 2026-11-14` backfill-i.
7. **Testlər.** `pytest`: keyfiyyət yoxlamaları və watermark pəncərəsi üçün süni "pis" data ilə unit testlər.
8. **Hesabat.** `REPORT.md`: sorğu/retry sayı, endirilən və karantinə düşən sətirlər, DQ nəticələri,
   PM2.5 həddini ən çox aşan şəhər, ən isti/ən soyuq gün. Rəqəmlər `logs/pipeline.log`-dan götürülür.

## Təhvil

GitHub: `de-w5-M2026201208`. Repozitoriyada: `src/`, `dags/week5_M2026201208.py`, `tests/`, `logs/pipeline.log`,
`REPORT.md`, `DECISIONS.md`, `AI_USAGE.md`, `screenshots/`. Sirlər və `.env` yüklənmir.

## Öz qiymətləndirmə meyarlarım

| Meyar | Çəki |
|---|---|
| İnkremental extract (watermark, lookback, retry) | 20% |
| Data keyfiyyəti yoxlamaları və karantin | 25% |
| İdempotent load + inkrementallıq sübutu | 20% |
| Airflow DAG və backfill | 15% |
| Testlər, hesabat, log və qərar jurnalı | 20% |
