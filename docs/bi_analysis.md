# BI, аналітика та DataOps (Учасник 3, Максим)

Ця частина бере лише Silver і Gold від Назара та Ярополка і нічого в них не змінює. Усе, що вона створює, починається з `bi_` або `analysis_`.

## Що входить

| Об'єкт | Де | Що робить |
|---|---|---|
| Семантичний шар | [`sql/bi_views.sql`](../sql/bi_views.sql) → 11 в'юх `workspace.airwatch.bi_*` | Єдине джерело правди для дашборду, Genie і аналізу |
| `06_bi_refresh` | [`notebooks/06_bi_refresh.py`](../notebooks/06_bi_refresh.py) | Перевіряє, що всі вхідні таблиці є, і перестворює в'юхи |
| `07_analysis` | [`notebooks/07_analysis.py`](../notebooks/07_analysis.py) | Відповідає на Q1–Q4, пише `analysis_headlines` і повертає JSON |
| Дашборд AI/BI | [`dashboard/build_dashboard.py`](../dashboard/build_dashboard.py) → [`airwatch.lvdash.json`](../dashboard/airwatch.lvdash.json) | 4 сторінки, 15 датасетів, 27 віджетів |
| Genie space | [`genie/build_genie_space.py`](../genie/build_genie_space.py) → [`genie_space.json`](../genie/genie_space.json) | 10 в'юх, інструкції, 9 прикладів SQL, 6 питань-підказок |
| Job | [`jobs/airwatch_job.json`](../jobs/airwatch_job.json) | 8 задач від Bronze до аналізу з одним набором параметрів |
| Тести | [`tests/`](../tests) | Локальний PySpark на синтетичних даних, 13 тестів |

## Семантичний шар

| В'юха | Рядок | Звідки |
|---|---|---|
| `bi_station` | станція | `dim_station`, тільки `is_selected` |
| `bi_daily_pm25` | станція × день | `gold_daily_station` (PM2.5) + сезон, день тижня, `is_valid_day`, `exceeds_who` |
| `bi_hourly_pm25` | показання PM2.5 | `silver_measurements` + місцева година (Europe/Warsaw) |
| `bi_station_summary` | станція | частка днів понад норму, середні в сезоні та поза ним, `heating_ratio` |
| `bi_monthly_pm25` | станція × місяць | середнє і дні понад норму |
| `bi_forecast` | тестовий прогноз | `gold_predictions` + помилки моделі та базової |
| `bi_model_scorecard` | вибірка × (усі станції або одна) | `gold_model_metrics` у широкому вигляді + `improvement_pct` |
| `bi_anomalies` | позначене показання | `gold_anomalies` + станція |
| `bi_anomaly_rates` | станція × параметр | частка позначених показань (кожне показання рахується один раз) |
| `bi_quarantine_summary` | правило × станція × параметр | `silver_quarantine` |
| `bi_dq_checks` | перевірка | останній результат кожної перевірки з `dq_audit` |

Домовленості:
- **Повний день** означає щонайменше 18 годин вимірювань (75 %). Перевищення ВООЗ рахується тільки на повних днях: середній PM2.5 за добу понад 15 µg/m³. Довгострокова норма ВООЗ становить 5 µg/m³.
- **Опалювальний сезон** триває з жовтня по квітень, як у `gold_features`.
- Дати в Gold це дати UTC. Година доби в `bi_hourly_pm25` місцева (CET/CEST), бо Польща і Чехія в одному поясі.

## Чотири питання і де відповідь

| Питання | Запити в `07_analysis` | Сторінка дашборду |
|---|---|---|
| Q1. Де і як часто перевищується норма ВООЗ | `q1_overall`, `q1_by_station`, `q1_by_season`, `q1_by_weekday`, `q1_by_hour` | 1 · Якість повітря і норма ВООЗ |
| Q2. Вплив опалювального сезону | `q2_heating`, `q2_by_station` | 2 · Опалювальний сезон |
| Q3. Модель vs «завтра = сьогодні» | `q3_overall`, `q3_test_detail`, `q3_by_station` | 3 · Прогноз на завтра |
| Q4. Надійність сенсорів | `q4_overall`, `q4_by_provider`, `q4_by_rule`, `q4_quarantine` | 4 · Якість даних і аномалії |

Приклади SQL у Genie це ті самі запити, тому Genie, ноутбук і дашборд дають однакові числа.

## Результати на повних даних

Запуск 2026-12-09: `06_bi_refresh` (task run `1016484513300460`) і `07_analysis` (task run `434553667557453`) у run `298764896536338`. Повний JSON лежить у [analysis_results.json](analysis_results.json). Період: 2025-01-01 – 2026-10-31, 9 станцій.

**Q1. Норма ВООЗ (добове PM2.5 понад 15 µg/m³).** Перевищення в 2 095 із 5 007 повних днів станцій, тобто 41,8 %. Середнє PM2.5 17,9 µg/m³. Найгірша станція Kraków, Petrażyckiego (low-cost): 63,1 % днів, середнє 27,9, це в 5,6 раза вище річної норми ВООЗ. Найкраща Gdańsk, ul. Wyzwolenia: 27,8 %. За сезонами: зима 73,9 %, весна 48,7 %, осінь 35,9 %, літо 14,1 %. За годинами доби (місцевий час) максимум о 03:00 (20,5 µg/m³), мінімум о 16:00 (14,0). У будні й вихідні різниця мала: від 16,6 у понеділок до 19,1 у середу.

**Q2. Опалювальний сезон.** Середнє PM2.5 в опалювальний сезон 23,95 µg/m³, поза ним 10,33, тобто в 2,32 раза більше. На опалювальний сезон припадає 84,9 % усіх днів із перевищенням. Найсильніше ефект на станціях Kraków, ul. Bulwarowa (2,73) і Warszawa, ul. Wokalna (2,71), найслабше на приморській Gdańsk, ul. Leczkowa (1,76).

**Q3. Модель проти «завтра = сьогодні».** На test (982 прогнози, 2026-06-22 – 2026-10-31) MAE моделі 4,33 проти 4,54 у baseline, тобто краще на 4,7 %. На validation MAE 7,68 проти 8,46, краще на 9,2 %. Модель точніша на 7 із 9 станцій, найбільше в Gdańsku (+25,5 % і +23,5 %). На двох low-cost станціях вона гірша за baseline: Prague, Stodůlky (−6,2 %) і Kraków, Petrażyckiego (−15,1 %).

**Q4. Надійність сенсорів.** Аномалією позначено 62 946 із 555 278 показань (11,34 %). Державні станції 8,49 %, low-cost 18,89 %. Для самого PM2.5 картина протилежна: 7,43 % у державних і 3,36 % у low-cost. За правилами: `sudden_jump` 43 056, `robust_z_score` 22 197, `frozen_value` 862 (на 8 із 9 станцій). У карантин потрапили 10 355 рядків, усі через від'ємні значення.

## Що розгорнуто

| Об'єкт | Де |
|---|---|
| 11 в'юх `bi_*` + `analysis_headlines` (14 рядків) | `workspace.airwatch` |
| Дашборд «AirWatch - air quality» | [опублікована версія](https://dbc-1766f78b-980d.cloud.databricks.com/dashboardsv3/01f1f415da6b1161a41245d2ac51bea0/published) |
| Genie space «AirWatch - air quality analyst» | space id `01f1f41973cd1370b6e2e86e32972aea`. Перевірка: на питання про частку днів із перевищенням Genie відповів 41,84 % (2 095 / 5 007), як і `07_analysis` |
| Job `airwatch-end-to-end` | [ID 736562954884747](https://dbc-1766f78b-980d.cloud.databricks.com/jobs/736562954884747) |

## Як розгорнути в Databricks

1. **Код.** Оновити Git folder до `main`. Ноутбуки знаходять корінь репозиторію самі, як і в Gold.
2. **В'юхи і аналіз.** Запустити `06_bi_refresh`, потім `07_analysis` з віджетами `catalog=workspace`, `schema=airwatch`. Потрібні `USE_SCHEMA`, `SELECT` на таблиці Silver і Gold та `CREATE TABLE` на схему (для в'юх і `analysis_headlines`).
3. **Дашборд.** Dashboards → Create → Import dashboard from file → `dashboard/airwatch.lvdash.json`. Вибрати serverless SQL warehouse і натиснути Publish. Для іншої схеми: `python dashboard/build_dashboard.py <catalog.schema>`.
4. **Genie.** `databricks genie create-space <warehouse_id> "$(cat genie/genie_space.json)" --title "AirWatch - air quality analyst"`, або в UI: New Genie space → додати 10 в'юх `bi_*` і вставити інструкції та приклади з JSON.
5. **Job.** `databricks jobs create --json @jobs/airwatch_job.json`. Job бере код з `main` на GitHub і запускає задачі на serverless. Параметр `source_mode=volume` бере вже завантажені файли з `raw/daily`. Задачі `ml_train` і `anomalies` після `validate`/`gold_build` йдуть паралельно, а `bi_refresh` чекає обидві.

## Тести

```bash
pip install -r requirements-test.txt
python -m pytest -q tests
```

Тести будують маленький синтетичний lakehouse. Gold у тестах будується справжнім кодом Ярополка (`build_daily_station`, `build_anomalies`), тому тести перевіряють і контракт між частинами 2 і 3. Далі тести запускають `sql/bi_views.sql`, усі headline-запити й кожен датасет дашборду і звіряють результати з порахованими вручну значеннями: повні дні, перевищення ВООЗ, `heating_ratio`, місцеву годину, `improvement_pct`, частку аномалій. Окремо перевіряється DAG Job і структура Genie space.
