# Restaurant Orders Pipeline - Run Report
Run date: **2026-12-18**

## 1. Batch (Spark SQL) - history up to 2023-11-01
* Raw rows: 17534 | history rows: 16117 | kept after cleaning: **15726** | rejected: 391
* Period: 2022-01-01 to 2023-10-31 | customers: 100 | orders: 15726
* Revenue: **314008.0** | average order value: 19.97
* Best weekday by average daily revenue: **Sun** (485.36)

**Revenue by category**

| category | orders | revenue | revenue_share_pct | avg_order_value |
|---|---|---|---|---|
| Main Dishes | 3205 | 148679.0 | 47.3 | 46.39 |
| Starters | 3175 | 55431.0 | 17.7 | 17.46 |
| Desserts | 3138 | 52566.0 | 16.7 | 16.75 |
| Side Dishes | 3112 | 36781.0 | 11.7 | 11.82 |
| Drinks | 3096 | 20551.0 | 6.5 | 6.64 |

**Top 5 items by revenue**

| item | category | units | revenue |
|---|---|---|---|
| Pasta Alfredo | Main Dishes | 3156 | 37872.0 |
| Grilled Chicken | Main Dishes | 2483 | 37245.0 |
| Steak | Main Dishes | 1777 | 35540.0 |
| Salmon | Main Dishes | 1249 | 22482.0 |
| Vegetarian Platter | Main Dishes | 1110 | 15540.0 |

**Customers split into spend quartiles**

| spend_quartile | customers | revenue | revenue_share_pct |
|---|---|---|---|
| 1 | 25 | 89394.5 | 28.5 |
| 2 | 25 | 81392.5 | 25.9 |
| 3 | 25 | 75554.0 | 24.1 |
| 4 | 25 | 67667.0 | 21.5 |

## 2. Machine learning (Spark ML) - predict order value before the quantity is known
Train rows: 12685 | test rows: 3041 | best model: **Linear Regression**

| Model | RMSE | MAE | R2 |
|---|---|---|---|
| Baseline (always the mean) | 19.073 | 13.4367 | -0.0 |
| Linear Regression | 11.644 | 8.0617 | 0.6273 |
| Random Forest (20 trees) | 11.7064 | 8.1305 | 0.6233 |
| Random Forest (tuned, CV) | 11.7165 | 8.1262 | 0.6226 |

## 3. Real-time (Structured Streaming) - orders from 2023-11-01 to 2023-12-31 replayed as a stream
* Orders processed: **1378** in 21 micro-batches | revenue: **26609.5**
* High-value orders flagged (>= 60.0): **90**
* The saved ML model on data it never saw: MAE **7.813** vs 12.955 for the "always the mean" baseline

**Live revenue by category**

| category | orders | revenue |
|---|---|---|
| Main Dishes | 256 | 11874.0 |
| Starters | 270 | 4613.0 |
| Desserts | 265 | 4317.0 |
| Side Dishes | 285 | 3768.0 |
| Drinks | 302 | 2037.5 |

**Live top items**

| item | category | orders | revenue |
|---|---|---|---|
| Grilled Chicken | Main Dishes | 59 | 2910.0 |
| Steak | Main Dishes | 43 | 2540.0 |
| Pasta Alfredo | Main Dishes | 71 | 2460.0 |
| Salmon | Main Dishes | 40 | 2214.0 |
| Vegetarian Platter | Main Dishes | 43 | 1750.0 |

## 4. How the pieces connect
`raw CSV -> [Airflow] -> batch cleaning -> clean parquet + menu lookups -> ML training -> saved model -> streaming job (reuses cleaning + menu + model) -> this report`
