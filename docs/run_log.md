# Журнал запусків

| Дата | Що | Де | Результат |
|---|---|---|---|
| 2026-10 / 2026-11 | Bronze → Silver → validate (Назар), повний і повторний запуск | Databricks Jobs, посилання в [bronze_silver.md](bronze_silver.md) | Silver 555 278 рядків, 9 станцій, блокувальних помилок немає, `rerun_unchanged` пройшов |
| 2026-12 | Gold, ML, аномалії (Ярополк) | Job run `793046783369127`, див. [handoffs.md](handoffs.md) | `gold_daily_station` 25 928, `gold_anomalies` 66 115, модель `pm25_forecaster:1`, test MAE 4.3265 vs 4.5397 |
| 2026-12-09 | BI-шар, аналіз, дашборд, Genie, Job (Максим) | локально, Windows, PySpark 3.5.3 | 4/13 тестів пройшли; 9 тестів зі Spark-датафреймами не запустилися через локальний збій Python-воркера Spark (падає навіть `parallelize().map()`, не пов'язано з кодом). SQL перевірено запуском `06`/`07` у Databricks (нижче) |
| 2026-12-09 | `06_bi_refresh` + `07_analysis` на повних даних | Databricks serverless, run `298764896536338` (repair після видачі прав на схему). Task runs: `06` `1016484513300460` (59 с), `07` `434553667557453` | Успіх. Рядків: `bi_station` 9, `bi_daily_pm25` 5 806, `bi_hourly_pm25` 124 211, `bi_monthly_pm25` 198, `bi_station_summary` 9, `bi_forecast` 982, `bi_model_scorecard` 20, `bi_anomalies` 66 115, `bi_anomaly_rates` 47, `bi_quarantine_summary` 30, `bi_dq_checks` 19, `analysis_headlines` 14. JSON у [analysis_results.json](analysis_results.json). Genie space `01f1f41973cd1370b6e2e86e32972aea` створено й перевірено |
| _заповнити_ | Повний Job `airwatch-end-to-end` | Databricks Jobs | _run id, тривалість, статус_ |
