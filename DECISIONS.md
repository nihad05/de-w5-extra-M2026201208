# DECISIONS.md — Qərar jurnalı (Tələbə ID: M2026201208, Həftə 5)

Fərdi parametrlər: şəhərlər `random.Random(2026201208).sample(10 şəhər, 3)` → **Mingəçevir, Naxçıvan, Lənkəran**;
data: Open-Meteo Historical Weather + Air Quality API (pulsuz, açarsız); saat qurşağı `Asia/Baku`.

---

## Q1. İnkremental üsul: şəhər üzrə watermark + lookback

**Qərar.** `etl_watermark(city, last_day)` cədvəli hər şəhər üçün son uğurla yüklənmiş günü saxlayır. Pəncərə:

```
start = INITIAL_START                         (watermark yoxdursa)
start = watermark − (lookback − 1)            (əks halda)
start = max(INITIAL_START, min(start, until − (lookback − 1)))
window = [start, until]
```

- `lookback = 2`: son 2 gün hər run-da yenidən endirilir.
  Səbəb: Open-Meteo arxivi son günləri sonradan düzəldir (reanaliz datası gecikmə ilə gəlir), hava keyfiyyəti modeli də yenilənir.
  Lookback gecikən düzəlişləri tutur. Bunun qiyməti hər run-da 2 əlavə gündür.
- Watermark **yalnız irəli** gedir: `greatest(köhnə, yeni)`. Köhnə günü təkrar işlətmək (Airflow "Clear") gələcək günləri yenidən endirmir və watermark-ı geri çəkmir.
- Watermark data ilə **eyni DuckDB tranzaksiyasında** yenilənir: data yazılıb watermark yazılmaması (və ya tərsi) mümkün deyil.

**Rədd edilən alternativlər.**
| Alternativ | Niyə rədd edildi |
|---|---|
| Hər run-da tam yenidən yükləmə | 14 günlük backfill-də hər şəhər üçün 105 gün əvəzinə 39 gün endirildi (≈ 2.7 dəfə az); bütün log üzrə 444 əvəzinə 138 şəhər-gün (69% az). Dövr uzandıqca fərq artır: tam yükləmə O(n²), inkremental O(n). |
| Yalnız Airflow `ds` (watermark-sız) | Run buraxılsa və ya gec işləsə, boşluq qalır və heç kim xəbər tutmur. Watermark "son nə yüklənib" sualına bazanın özündən cavab verir. |
| Lookback = 0 | Arxivin sonradan düzəltdiyi dəyərlər heç vaxt yenilənməz. |
| Bir watermark (bütün şəhərlər üçün) | Bir şəhərin uğursuzluğu digərlərini də geri çəkərdi. Şəhər üzrə watermark müstəqildir. |

---

## Q2. Data keyfiyyəti: `critical` və `warning`

**Qərar.** 7 yoxlama, iki ciddilik səviyyəsi:

| Yoxlama | Ciddilik | Uğursuz olanda |
|---|---|---|
| `schema` (bütün sütunlar var) | critical | pipeline dayanır |
| `keys_not_null` (`city`, `ts`) | critical | pipeline dayanır |
| `unique_city_ts` | critical | pipeline dayanır |
| `completeness_24h` (hər gün 24 saat) | critical | pipeline dayanır |
| `measurement_not_null` | warning | sətir karantinə |
| `valid_range` (fiziki diapazon: −40…50 °C, rütubət 0…100%, PM ≥ 0 …) | warning | sətir karantinə |
| `pm25_le_pm10` (PM2.5 PM10-un alt çoxluğudur) | warning | sətir karantinə |

Məntiq: **struktur** xətaları (sütun yoxdur, saat itib, dublikat) extract-ın özünün səhv işlədiyini göstərir, belə datanı yükləmək olmaz.
**Dəyər** xətaları isə ayrı-ayrı ölçmələrdir: bir pis saata görə bütün günü itirmək mənasızdır. Belə sətir karantinə gedir (`quarantine` cədvəli,
`dq_reason` + orijinal dəyərlər JSON-da), qalan sətirlər davam edir. Gold-da `valid_hours` sütunu neçə saatın hesablandığını göstərir.

Bütün nəticələr `dq_results` cədvəlinə yazılır (run_id, şəhər, pəncərə, yoxlama, ciddilik, uğurlu/uğursuz, pis sətir sayı).
Pipeline critical xəta ilə dayansa da nəticələr yazılır, çünki validate onları load-dan əvvəl özü yazır.

Airflow-da `validate` taskının `retries=0`-dır: keyfiyyət xətası deterministikdir, eyni datanı yenidən yoxlamaq nəticəni dəyişmir.

**Rədd edilən alternativlər.**
| Alternativ | Niyə rədd edildi |
|---|---|
| Hər xətada pipeline-ı dayandırmaq | Bir sensor xətası bütün şəhərin gününü bloklayardı. |
| Pis sətirləri səssizcə atmaq | İz qalmır: nə vaxt, niyə, nə qədər data itdi, bilinmir. Karantin bunu sübut edir və sonradan baxmağa imkan verir. |
| Great Expectations / pandera | Güclü alətlərdir, amma 7 yoxlama üçün ağır asılılıqdır və Airflow constraint faylı ilə versiya konflikti riski var. Öz yoxlamalarım 100 sətirdir, hər birini izah edə bilirəm və `pytest` ilə test olunub. |

---

## Q3. Saxlama: DuckDB, silver/gold üçün "köhnəni sil + upsert"

**Qərar.** `data/warehouse.duckdb`. Pəncərə daxilində:
1. Yeni datada olmayan açarlar silinir (`DELETE … WHERE city=? AND day BETWEEN ? AND ? AND ts NOT IN (yeni açarlar)`).
   Məsələn, bir saat əvvəl təmiz idi, indi karantinə düşüb.
2. Qalanlar `INSERT … ON CONFLICT (city, ts) DO UPDATE` ilə upsert olunur (gold üçün `(city, day)`).
3. Karantin cədvəlində açar yoxdur, pəncərə tamamilə silinib yenidən yazılır.

**Niyə "əvvəl sil, sonra hamısını yaz" deyil?** İlk versiya belə idi və eyni günün ikinci run-unda çökdü:
`ConstraintException: Duplicate key "city: mingachevir, ts: 2026-11-02 00:00:00"`. DuckDB eyni tranzaksiyada silinən açarı
yenidən insert etməyə icazə vermir (sənədləşdirilmiş "over-eager constraint checking" məhdudiyyəti). Bunu 5 sətirlik testlə təsdiqlədim:
`DELETE + INSERT` → xəta, `INSERT … ON CONFLICT DO UPDATE` → işləyir.

**Rədd edilən alternativlər.**
| Alternativ | Niyə rədd edildi |
|---|---|
| SQLite (Həftə 4-dəki kimi) | Analitik sorğular (`GROUP BY`, `FILTER`) üçün DuckDB daha uyğundur; Parquet-i birbaşa oxuyur. |
| PostgreSQL | Server və şifrə idarəsi tələb edir (`.env` repoya yüklənmir), lokal layihə üçün artıqdır. |
| Hər tranzaksiyada `DELETE` + `INSERT` | DuckDB məhdudiyyətinə görə işləmir (yuxarıda). |

---

## Q4. Partisiyalama: mənbə → şəhər → gün

`bronze/<weather|air>/city=<slug>/date=<gün>.json`, `silver|quarantine|gold/city=<slug>/date=<gün>.parquet`.
API bir sorğuda bir neçə günü qaytarır, amma cavab **günlərə bölünüb** yazılır. Lookback-də yenidən endirilən gün sadəcə öz faylını əvəz edir.
Hive-style `key=value` adları DuckDB/pyarrow tərəfindən avtomatik sütun kimi oxunur.

**Rədd edilən alternativ:** bir sorğu = bir fayl (`<start>_<end>.json`). Eyni gün fərqli pəncərələrdə müxtəlif fayllarda olardı,
transform dublikatları ayırmalı olardı.

---

## Q5. Retry parametrləri (real API üçün)

`timeout=20 s`, `max_retries=5`, `base=1 s`, `cap=30 s`, full jitter, `Retry-After`-ə hörmət (30 s ilə məhdud).
Həftə 4-dəki mock-dan fərqli olaraq, real API nadir hallarda xəta verir, amma bəzən yavaşdır: bir sorğu 13.6 s çəkdi.
Ona görə timeout 5 s-dən 20 s-ə qaldırıldı. Open-Meteo pulsuz limiti gündə 10 000 sorğudur, 14 günlük backfill isə təxminən 84 sorğu edir.
