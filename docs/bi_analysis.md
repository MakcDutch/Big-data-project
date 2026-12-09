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
