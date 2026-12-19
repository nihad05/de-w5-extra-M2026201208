# AI_USAGE.md — Süni intellektdən istifadə

**Alət:** Claude Code (Anthropic), terminalda agent rejimində.

## Harada və necə

| Hissə | AI nə etdi | Mən nə etdim / yoxladım |
|---|---|---|
| Layihə ideyası (`TASK.md`) | Həftə 1–4-ün davamı kimi mövzu və tələbləri təklif etdi | Mövzunu (inkremental + data keyfiyyəti) özüm seçdim |
| `src/extract.py`, `src/http_client.py` | Open-Meteo sorğuları, günlərə bölmə, retry (Həftə 4-dəki koddan uyğunlaşdırıldı) | Bronze fayllarını `jq` ilə yoxladım |
| `plan_window` | Watermark + lookback düsturunu yazdı | 6 halı `tests/test_incremental.py`-də yoxladım |
| `src/quality.py` | 7 yoxlamanı və karantin məntiqini yazdı | Hər yoxlama üçün süni "pis" data ilə test (`tests/test_quality.py`) |
| `src/load.py` | DuckDB upsert-i yazdı | DuckDB-nin `DELETE + INSERT` məhdudiyyətini ayrıca testlə təsdiqlədim (DECISIONS Q3) |
| `dags/week5_M2026201208.py` | TaskFlow DAG-ı yazdı | `airflow dags test` və backfill |
| `DECISIONS.md`, `REPORT.md` | Mətnin qaralaması | Rəqəmlər `src/log_report.py`-dan (logdan) |

## İzah edə bilməli olduğum əsas yerlər

- Pəncərə düsturu: niyə `watermark − (lookback − 1)` və niyə `min(…, until − (lookback − 1))`.
- Niyə watermark `greatest()` ilə yenilənir və data ilə eyni tranzaksiyadadır.
- `critical` və `warning` fərqi; niyə `validate` taskında `retries=0`.
- `reasons.where(~bad, reasons + name + ";")`: bir sətir bir neçə səbəblə karantinə düşə bilir.
- DuckDB-də niyə `DELETE + INSERT` deyil, "köhnəni sil + upsert".
- Lookback-i dəyişmək: `python -m src.pipeline --until 2026-11-14 --lookback-days 5`.
