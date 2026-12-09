# Передача Silver Ярополку

## Ранній зразок

Знімок Parquet доступний у `/Volumes/workspace/airwatch/raw/handoffs/sample_PL_2025-01-01_2025-02-01_cap2/`. У каталозі `silver_measurements` є **19 177** рядків із контрактними полями, а `dim_station` містить метадані п’яти відібраних станцій. Ярополку надано `USE_SCHEMA` і `READ_VOLUME` для зразка та `SELECT` на контрактні таблиці `silver_measurements` і `dim_station`.

```python
root = "/Volumes/workspace/airwatch/raw/handoffs/sample_PL_2025-01-01_2025-02-01_cap2"
silver = spark.read.parquet(f"{root}/silver_measurements")
stations = spark.read.parquet(f"{root}/dim_station")
```

Період включає січень 2025 року за UTC. Межі — `2025-01-01` включно та `2025-02-01` невключно. Усі п’ять станцій належать до державних мереж Польщі. Зразок придатний для розробки Gold і навчального прогону. Для порівняння країни й типу джерела використовуйте повний Silver. Знімок має окремий шлях і залишається доступним після повного запуску.

| `location_id` | Місто | Покриття PM2.5 |
|---:|---|---:|
| 10516 | Kraków | 100,00% |
| 10566 | Wrocław | 99,46% |
| 10627 | Jarosław | 93,95% |
| 10776 | Warszawa | 100,00% |
| 3285962 | Gdańsk | 100,00% |

Усі блокувальні перевірки пройшли. На рівні польських станцій-кандидатів 105 від’ємних значень потрапили до карантину. [Запуск раннього зразка](https://dbc-1766f78b-980d.cloud.databricks.com/?o=7474659920821008#job/650511621880425/run/212544062932630)

## Ярополк: Gold, ML і аномалії

Гілка: `yaropolk-feature`.

Підготовлено ноутбуки `04_gold_build.py`, `05_ml_train.py`, `05b_anomalies.py`. Код функцій лежить у `src/airwatch/gold.py`.

### Вхід

Ранній семпл від Назара: Parquet у `/Volumes/workspace/airwatch/raw/handoffs/sample_PL_2025-01-01_2025-02-01_cap2/`. Для запуску на семплі прочитати `silver_measurements` із цього шляху; повний пайплайн публікує `workspace.airwatch.silver_measurements`. Схема: `location_id`, `sensor_id`, `parameter`, `unit`, `ts_utc`, `value`. Час у UTC, значення типізовані й одиниці уніфіковані.

### Вихід

- `gold_daily_station`: добове середнє, максимум, число різних годин та `exceeds_who` для PM2.5 понад 15.
- `gold_features`: лаги 1/2/7 днів, ковзне середнє за 7 днів, календарні ознаки та `target_next_day`.
- `gold_predictions`: тестовий прогноз, baseline «завтра = сьогодні» та `model_version` у форматі `catalog.schema.pm25_forecaster:<registry_version>`.
- `gold_model_metrics`: MAE/RMSE загалом та окремо для станцій; назви метрик для станцій мають формат `station:<location_id>:<metric>`.
- `gold_anomalies`: заморожені показання, стрибки та robust z-score. `score` залежить від `rule`: довжина серії, підписана зміна або robust z-score.

Пороги аномалій задаються віджетами `frozen_hours`, `jump_threshold` і `robust_z_threshold`. MLflow використовує тимчасовий шлях `/Volumes/workspace/default/airwatch_mlflow_tmp/sparkml`, оскільки Spark ML на Serverless вимагає writable UC Volume. Реєстрація моделі очікує Unity Catalog registry та дозвіл на створення `workspace.airwatch.pm25_forecaster`.

Ноутбуки підготовлені для Databricks Serverless. `00_config` знаходить Git-папку через абсолютний Workspace-шлях, а ноутбуки Gold самостійно встановлюють імпортний шлях. У Free Edition serverless compute доступний без оплати, з лімітами використання.

Для запису Gold користувачу потрібні `USE_CATALOG`, `USE_SCHEMA` і `CREATE TABLE` на `workspace.airwatch`. MLflow в Serverless потребує Spark ML environment version 4+, запис у тимчасовий UC Volume та `CREATE MODEL` на `workspace.airwatch` для реєстрації моделі.

### Поточний стан

`04_gold_build` успішно запущено на повній Silver: `gold_daily_station` має 25 928 рядків. `05b_anomalies` успішно створив `gold_anomalies` із 66 115 рядками.

ML-запуск успішний: Databricks Job run `793046783369127` ([сторінка запуску](https://dbc-1766f78b-980d.cloud.databricks.com/?o=7474659920821008#job/937255282249404/run/793046783369127)). Модель зареєстрована в Unity Catalog як `workspace.airwatch.pm25_forecaster:1`. У `gold_predictions` записано 982 тестові рядки, у `gold_model_metrics` — 80 метрик (загальні та по станціях для validation/test). На test MAE моделі — `4.3265`, baseline MAE («завтра = сьогодні») — `4.5397`; модель краща приблизно на 4,7%. Test RMSE: модель `6.2500`, baseline `6.6016`. Для UC реєстрації `05_ml_train.py` передає MLflow сигнатуру входів/виходу, а для Spark ML Serverless використовує тимчасовий volume `workspace.default.airwatch_mlflow_tmp` через `dfs_tmpdir`.

Блок Ярополка з Gold, ML і аномаліями виконаний на поточному повному Silver. Вихідні Gold-таблиці доступні в `workspace.airwatch` для наступного учасника.

## Максим: BI, аналіз, Genie, Job і презентація

Гілка: `p3-bi-analysis`. Бере лише таблиці Назара та Ярополка і створює тільки об'єкти `bi_*` та `analysis_headlines`. Подробиці в [bi_analysis.md](bi_analysis.md).

- 11 в'юх `bi_*` у `workspace.airwatch` з [`sql/bi_views.sql`](../sql/bi_views.sql), ноутбук `06_bi_refresh`.
- `07_analysis` відповідає на Q1–Q4, пише `analysis_headlines` і повертає JSON із числами для презентації.
- Дашборд AI/BI (4 сторінки) і Genie space згенеровані кодом; Job `airwatch-end-to-end` описаний у [`jobs/airwatch_job.json`](../jobs/airwatch_job.json).
- 13 тестів на локальному PySpark, включно з Gold-функціями Ярополка на синтетичних даних.

Стан: `06_bi_refresh` і `07_analysis` успішно відпрацювали на повних даних 2026-12-09. Дашборд опубліковано, Genie space створено, Job `airwatch-end-to-end` створено. Числа для Q1–Q4 є в [bi_analysis.md](bi_analysis.md) і [analysis_results.json](analysis_results.json), запуски записано в [run_log.md](run_log.md). Залишився повний прогін Job від початку до кінця.
