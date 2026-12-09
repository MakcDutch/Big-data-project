# Журнал запусків

| Дата | Що | Де | Результат |
|---|---|---|---|
| 2026-10 / 2026-11 | Bronze → Silver → validate (Назар), повний і повторний запуск | Databricks Jobs, посилання в [bronze_silver.md](bronze_silver.md) | Silver 555 278 рядків, 9 станцій, блокувальних помилок немає, `rerun_unchanged` пройшов |
| 2026-12 | Gold, ML, аномалії (Ярополк) | Job run `793046783369127`, див. [handoffs.md](handoffs.md) | `gold_daily_station` 25 928, `gold_anomalies` 66 115, модель `pm25_forecaster:1`, test MAE 4.3265 vs 4.5397 |
| 2026-12-09 | BI-шар, аналіз, дашборд, Genie, Job (Максим) | локально, Windows, PySpark 3.5.3 | 4/13 тестів пройшли; 9 тестів зі Spark-датафреймами не запустилися через локальний збій Python-воркера Spark (падає навіть `parallelize().map()`, не пов'язано з кодом). SQL перевірено запуском `06`/`07` у Databricks (нижче) |
| _заповнити_ | `06_bi_refresh` + `07_analysis` на повних даних | Databricks | _кількість рядків в'юх, JSON з `07_analysis`_ |
| _заповнити_ | Повний Job `airwatch-end-to-end` | Databricks Jobs | _run id, тривалість, статус_ |
