# AirWatch Lakehouse

Моніторинг якості повітря, пошук несправних сенсорів і прогноз PM2.5 на наступний день на Databricks. Фінальний проєкт курсу «Технології обробки великих даних», УКУ, 2026–2027.

**Команда «начальніки»:** Назар (Data Engineering), Ярополк (Gold, ML, аномалії), Максим (BI, аналітика, DataOps, презентація). Розподіл роботи описано в [TEAM_PLAN.md](TEAM_PLAN.md), передачі між частинами в [docs/handoffs.md](docs/handoffs.md).

## Питання проєкту

1. Де і як часто перевищується денна норма ВООЗ для PM2.5 (15 µg/m³), і як це залежить від сезону, дня тижня та години?
2. Наскільки опалювальний сезон підвищує рівень PM2.5?
3. Чи прогнозує модель Spark ML середній PM2.5 на завтра краще, ніж «завтра = сьогодні»?
4. Наскільки надійні сенсори: яка частка показань підозріла і в яких станцій?

## Дані

[Архів OpenAQ](https://docs.openaq.org/aws/about) у публічному бакеті S3 `openaq-data-archive`: один `csv.gz` на станцію на день, погодинні значення.

- **Обсяг:** Польща та Чехія, з 2025-01-01 до 2026-11-01 (UTC), не більше двох станцій на місто.
- **Відбір станцій:** PM2.5 є щонайменше у 70 % годин, і станція працює весь період.
- **Результат відбору:** 9 станцій (Варшава, Краків, Вроцлав, Ярослав, Гданськ, Прага). Серед них є державні станції та дешеві сенсори. Список у [data/stations.csv](data/stations.csv).

## Архітектура

```
OpenAQ S3 ──Auto Loader──▶ Bronze ──типізація, одиниці, дедуплікація──▶ Silver ──▶ Gold ──▶ BI-в'юхи ──▶ дашборд AI/BI
 5 896 файлів   (стрімінг)    567 578 рядків   карантин + dq_audit       555 278   │          bi_*        Genie space
                                                                               │                    07_analysis
                                                     ML: GBTRegressor + MLflow ◀┤
                                                     аномалії сенсорів        ◀┘
```

| Крок | Ноутбук | Автор | Вихід |
|---|---|---|---|
| Bronze | `01_bronze_ingest` | Назар | `bronze_measurements` (Auto Loader, `availableNow`) |
| Silver | `02_silver_build` | Назар | `silver_measurements`, `dim_station`, `silver_quarantine` |
| Якість | `03_validate` | Назар | `dq_audit`; блокувальні перевірки зупиняють Job; бенчмарк форматів |
| Gold | `04_gold_build` | Ярополк | `gold_daily_station`, `gold_features` |
| ML | `05_ml_train` | Ярополк | модель `pm25_forecaster` у UC, `gold_predictions`, `gold_model_metrics` |
| Аномалії | `05b_anomalies` | Ярополк | `gold_anomalies` |
| BI | `06_bi_refresh` | Максим | 11 в'юх `bi_*` з [sql/bi_views.sql](sql/bi_views.sql) |
| Аналіз | `07_analysis` | Максим | відповіді на Q1–Q4, `analysis_headlines` |

Усе запускається одним Job: [jobs/airwatch_job.json](jobs/airwatch_job.json), 8 задач, спільні параметри.

## Результати

| Що | Число | Джерело |
|---|---|---|
| Bronze | 567 578 рядків з 5 896 файлів | [docs/bronze_silver.md](docs/bronze_silver.md) |
| Silver | 555 278 рядків, 9 станцій, покриття PM2.5 від 76,1 % до 94,4 % | там само |
| Карантин | 10 355 рядків (від'ємні значення), блокувальних помилок 0 | там само |
| Повторний запуск | кількості й контрольні суми збіглися (`rerun_unchanged`) | там само |
| Формати | Delta займає 2,41 МБ проти 3,62 МБ у CSV.gz, повне сканування 0,44 с проти 3,00 с | [docs/file_formats.md](docs/file_formats.md) |
| Gold | `gold_daily_station` 25 928 рядків, `gold_anomalies` 66 115 | [docs/handoffs.md](docs/handoffs.md) |
| Прогноз (test) | MAE моделі 4,33 µg/m³ проти 4,54 у «завтра = сьогодні» (краще на 4,7 %); RMSE 6,25 проти 6,60 | там само |
| Q1. Норма ВООЗ | PM2.5 вище 15 µg/m³ у 41,8 % із 5 007 повних днів станцій (середнє 17,9). Найгірше Kraków, Petrażyckiego (63,1 %), найкраще Gdańsk, ul. Wyzwolenia (27,8 %). Взимку 73,9 %, влітку 14,1 % | [docs/analysis_results.json](docs/analysis_results.json), [docs/bi_analysis.md](docs/bi_analysis.md) |
| Q2. Опалювальний сезон | 23,95 проти 10,33 µg/m³ (у 2,32 раза більше). На опалювальний сезон припадає 84,9 % днів із перевищенням. По станціях співвідношення від 1,76 до 2,73 | там само |
| Q4. Надійність сенсорів | аномалією позначено 11,34 % показань: 8,49 % у державних станцій і 18,89 % у low-cost. Карантин: 10 355 від'ємних значень | там само |

## Як запустити

1. Підключити репозиторій як Git folder у Databricks.
2. Повний ланцюжок: `databricks jobs create --json @jobs/airwatch_job.json`, потім Run now. Окремі кроки й параметри описані в [docs/bronze_silver.md](docs/bronze_silver.md) і [docs/bi_analysis.md](docs/bi_analysis.md).
3. Дашборд: імпортувати [dashboard/airwatch.lvdash.json](dashboard/airwatch.lvdash.json). Genie: [genie/genie_space.json](genie/genie_space.json). Покроково в [docs/bi_analysis.md](docs/bi_analysis.md).

Права: `USE_CATALOG`, `USE_SCHEMA`, `CREATE TABLE`, `CREATE MODEL` на `workspace.airwatch`, а також доступ до volume `raw` і тимчасового volume для Spark ML.

## Тести

```bash
pip install -r requirements-test.txt
python -m pytest -q tests
```

13 тестів на локальному PySpark перевіряють BI-шар, headline-запити, датасети дашборду, Genie space і DAG Job. Gold у тестах будується тими самими функціями, що й у продакшн-ноутбуках.

## Структура

```
notebooks/   00–07: пайплайн від Bronze до аналізу
src/airwatch/  archive, quality, benchmark (Назар) · gold (Ярополк) · analysis (Максим)
sql/         BI-в'юхи
dashboard/   генератор і JSON дашборду AI/BI
genie/       генератор і JSON Genie space
jobs/        визначення Databricks Job
tests/       локальні тести
data/        реєстр станцій
docs/        контракти, передачі, бенчмарк, журнал запусків
```
