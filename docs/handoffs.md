# Handoffs

## Ярополк: Gold, ML і аномалії

Гілка: `yaropolk-feature`.

Підготовлено ноутбуки `04_gold_build.py`, `05_ml_train.py`, `05b_anomalies.py` і спільний `00_config.py`. Код функцій лежить у `src/airwatch/gold.py`.

### Вхід

Ноутбуки очікують `silver_measurements` у Unity Catalog. Мінімальна схема: `location_id`, `sensor_id`, `parameter`, `unit`, `ts_utc`, `value`. `ts_utc` має бути UTC, а `value` — числовим уніфікованим значенням. Віджетами задаються `catalog` і `schema` (типово `workspace.airwatch`).

### Вихід

- `gold_daily_station`: добове середнє, максимум, число різних годин та `exceeds_who` для PM2.5 понад 15.
- `gold_features`: лаги 1/2/7 днів, ковзне середнє за 7 днів, календарні ознаки та `target_next_day`.
- `gold_predictions`: тестовий прогноз, baseline «завтра = сьогодні» та `model_version` (MLflow run ID).
- `gold_model_metrics`: MAE/RMSE загалом та окремо для станцій; для станцій назва метрики має формат `station:<location_id>:<metric>`.
- `gold_anomalies`: заморожені показання, стрибки та robust z-score. Для `score` значення — довжина серії, підписана зміна або robust z-score відповідно до `rule`.

Пороги аномалій задаються віджетами `frozen_hours`, `jump_threshold` і `robust_z_threshold`. Реєстрація моделі очікує Unity Catalog registry та дозвіл на створення моделі `catalog.schema.pm25_forecaster`.

### Поточний стан

Код готовий для інтеграції, але ще не запускався на реальних даних: Silver-таблиця поки не надана. Перед запуском варто звірити назви колонок і одиниці з фактичною Silver-схемою.
