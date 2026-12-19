# Restaurant Orders - End-to-End Big Data Pipeline

**Spark SQL -> Spark ML -> Spark Structured Streaming -> Apache Airflow**
Final project, Big Data course (Spark & Airflow).

## 1. The idea

A restaurant sells 26 dishes in 5 categories. We have two years of orders
(`data/raw/restaurant_sales_data.csv`, 17,534 rows, 2022-01-01 to 2023-12-31).
We split them **by time** the way it happens in real life:

* **The past** (before 2023-11-01, 16,117 orders): cleaned and analysed in batch, used to train a model.
* **The future** (Nov-Dec 2023, 1,417 orders): never seen by the batch job or the model.
  It is replayed as a live stream of new orders.

```
                         +--------------------- Apache Airflow DAG (daily) ---------------------+
                         |                                                                       |
 raw CSV --> check_input --> batch_processing --> train_model --> streaming_job --> build_report
                               (Spark SQL)        (Spark ML)    (Structured Streaming)
                                  |                   ^                ^  ^
                                  |  clean parquet ---+                |  |
                                  +-- menu + price lookups ------------+  |
                                                      saved model -------+
```

The tasks are really connected (not four separate exercises):

| Produced by | Used by | What |
|---|---|---|
| batch_processing | train_model | clean orders (parquet, partitioned by year/month) |
| batch_processing | streaming_job | menu + (category, price) lookup tables used to repair dirty live orders |
| train_model | streaming_job | the saved Spark ML `PipelineModel`, used to score every live order |
| `common.clean_orders()` | batch AND streaming | the same cleaning function runs on a static and on a streaming DataFrame |
| all steps | build_report | one Markdown report with the results of every task |

## 2. Dataset

`data/raw/restaurant_sales_data.csv`: `Order ID, Customer ID, Category, Item, Price, Quantity, Order Total, Order Date, Payment Method`.

Data-quality facts we measured (and the cleaning rules are built on them):

* Missing values: Item 1,758 - Price 876 - Payment Method 1,082 - Quantity 430 - Order Total 430.
* Every item has exactly **one fixed price**, and `Order Total = Price x Quantity` in 100% of complete rows.
  So missing prices / quantities / totals can often be **recomputed** instead of dropped.
* Rows where quantity and total are both missing cannot be recovered -> rejected (2.4% of the history).
* The data looks synthetic (categories and payment methods are almost perfectly balanced, quantity is uniform 1-5).
  Analysis results are real for this dataset, but there is little hidden structure for ML to find (see section 6).

## 3. What each task does

| Task | Script | What it does |
|---|---|---|
| 1. Batch (Spark SQL) | `src/batch_processing.py` | Explicit schema, data-quality report, repair rules, validation, partitioned Parquet (`year/month`, partition pruning shown with `explain()`), 10 Spark SQL business questions with window functions (LAG, RANK, NTILE, running share) and CTEs. Results saved as CSV. |
| 2. Streaming | `src/streaming_job.py` + `src/stream_producer.py` | Producer drops a CSV file every few seconds (atomic move). Spark reads the folder (`maxFilesPerTrigger=1`), cleans with the same function, stream-static joins with the menu, watermark (1 day) + `dropDuplicates`, then 3 live queries: **scored orders** (ML prediction + high-value flag >= 60), **daily revenue per category** (1-day event-time window, update mode), **running item leaderboard** (stateful aggregation, complete mode). |
| 3. ML (Spark ML) | `src/train_model.py` | Predict `order_total` **before the quantity is known**. Pipeline: StringIndexer -> OneHotEncoder -> VectorAssembler -> model. Baseline vs Linear Regression vs Random Forest vs Random Forest tuned with 3-fold CrossValidator. Best PipelineModel saved and reloaded to predict new orders. |
| 4. Orchestration | `dags/restaurant_pipeline_dag.py` | `check_input >> batch_processing >> train_model >> streaming_job >> build_report`. Daily schedule, 2 retries, execution timeout, `max_active_runs=1`, run date passed with `{{ ds }}`. Each step is idempotent (outputs overwritten / checkpoints reset), so retries are safe. |

## 4. Project structure

```
restaurant_pipeline/
├── data/raw/restaurant_sales_data.csv
├── src/
│   ├── common.py            paths, Spark session, clean_orders()
│   ├── check_input.py       step 0: Java / PySpark / numpy / file checks
│   ├── batch_processing.py  step 1: Spark SQL
│   ├── train_model.py       step 2: Spark ML
│   ├── stream_producer.py   event simulator
│   ├── streaming_job.py     step 3: Structured Streaming
│   └── build_report.py      step 4: final report
├── dags/restaurant_pipeline_dag.py
├── run_pipeline.sh          run everything without Airflow
├── requirements.txt
└── docs/sample_output/      results of one real run
```
Everything the pipeline writes goes to `output/` (ignored by git).

## 5. How to run

Tested with: Python 3.12, Java 17 and Java 21, PySpark 4.0.5, Apache Airflow 3.4.1 (Linux). On Windows use WSL (Ubuntu); Airflow does not run natively on Windows.

### 5.1 Install
```bash
sudo apt update && sudo apt install -y openjdk-17-jre-headless python3-venv   # Spark 4 needs Java 17 or 21
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt                                                # pyspark + numpy
```

### 5.2 Run the steps one by one (best way to understand and demo)
```bash
python src/check_input.py          # ~5 s   "All input checks passed."
python src/batch_processing.py     # ~1 min
python src/train_model.py          # ~2 min
python src/streaming_job.py        # ~4 min on a 1-core machine (producer + stream together)
python src/build_report.py         # seconds -> output/reports/pipeline_report.md
```
Or everything at once: `./run_pipeline.sh`

**Live streaming demo in two terminals** (nicer for a presentation):
```bash
# terminal 1: start the stream first (it empties the input folder, then waits for files)
python src/streaming_job.py --no-producer --duration 120 --hold 300
# terminal 2: send one file every 5 seconds
python src/stream_producer.py --interval 5 --days-per-file 7
```

### 5.3 Run with Airflow
```bash
PYV=$(python -c 'import sys;print(f"{sys.version_info.major}.{sys.version_info.minor}")')
pip install "apache-airflow==3.4.1" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-${PYV}.txt"

export AIRFLOW_HOME=$PWD/airflow_home
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone            # prints the admin password; UI at http://localhost:8080
```
In the UI: open DAG `restaurant_orders_pipeline`, un-pause it, press **Trigger**, watch the 5 tasks turn green in order (Graph view); open a task's **Logs** to see the Spark output.
The admin password is also saved in `airflow_home/simple_auth_manager_passwords.json.generated`.
Un-pausing the DAG makes Airflow start the latest scheduled run immediately, so one run is enough; pressing **Trigger** while it runs only queues a second run (`max_active_runs=1`).

Command-line alternative (no web UI), from the same shell:
```bash
airflow dags reserialize
airflow tasks test restaurant_orders_pipeline check_input 2026-12-18     # then batch_processing, train_model, streaming_job, build_report
```
Note: `airflow tasks test` always exits with code 0, even when the task fails. Look for `new_state=success` in its output.

## 6. Expected results (one real run, see `docs/sample_output/`)

**Batch**: 16,117 history rows -> 15,726 kept, 391 rejected (2.4%). Revenue 314,008; average order 19.97.
Main Dishes = 47.3% of revenue (3 dishes: Pasta Alfredo, Grilled Chicken, Steak). Drinks = 6.5%.
After repair: 0 nulls in item/price/quantity/total; 504 items stay `Unknown` and 864 payments `Unknown` (genuinely unrecoverable).

**ML** (3,041 test rows):

| Model | RMSE | MAE | R2 |
|---|---|---|---|
| Baseline (mean) | 19.07 | 13.44 | 0.00 |
| Linear Regression (best, saved) | 11.64 | 8.06 | 0.63 |
| Random Forest | 11.71 | 8.13 | 0.62 |
| Random Forest tuned (CV) | 11.72 | 8.13 | 0.62 |

R2 = 0.63 is close to the ceiling for this data: order value = price x quantity, the price is known, but the quantity
is uniform random 1-5, which no feature can predict. The simpler Linear Regression wins because the true relationship
is linear in price - more complexity does not help.

**Streaming**: 1,378 live orders processed in 21 micro-batches (1,417 arrive, 39 invalid are dropped);
live revenue 26,609.5; 90 high-value orders (>= 60) flagged; model MAE on never-seen data 7.81 vs 12.96 for the baseline.

## 7. Using the Spark UI (every job runs in local mode)

While a job is running open **http://localhost:4040** (the UI disappears when the script ends; keep it with
`SPARK_UI_HOLD=300 python src/batch_processing.py`, or `--hold 300` for the stream).

| Tab | What to look at in this project |
|---|---|
| **Jobs / Stages** | Each action (`count`, `collect`, `write`) = a job. Stages are split at shuffles: the `groupBy` / window queries in batch have a stage before and after the shuffle (8 partitions, set by `spark.sql.shuffle.partitions`). Click a stage -> task count, duration, skew between tasks, shuffle read/write. |
| **SQL / DataFrame** | The plan of every Spark SQL query: `BroadcastHashJoin` for the small menu table, `Exchange` = shuffle, `Window` for LAG/RANK/NTILE, partition filters on the Parquet scan. |
| **Storage** | The DataFrames we `cache()` (history, clean orders, train/test) and how much memory they use. |
| **Executors** | Local mode = one "driver" executor: memory used, task time, GC time. |
| **Structured Streaming** (stream job only) | One entry per query (`scored_orders`, `daily_category_revenue`, `item_leaderboard`): input rate vs process rate, batch duration, rows in state (watermark / dropDuplicates / aggregation). Input rate ~ one file per trigger. |
| **Environment** | Effective configs (timezone UTC, shuffle partitions, ANSI mode on in Spark 4). |

The ML job shows the cost of tuning: `CrossValidator` = 3 folds x 6 settings = 18 trainings, visible as many short jobs.

## 8. Design decisions worth explaining

* **Time-based split** instead of random: the stream is truly "the future", so the streaming MAE is an honest test.
* **Repair before drop**: prices/quantities/totals are recomputed from each other and from the menu; only unrecoverable rows are rejected, and the count is reported.
* **One cleaning function** for batch and streaming -> identical results, no duplicated logic.
* **Spark 4 runs in ANSI mode**: bad casts/divisions raise errors, so the code uses `try_to_timestamp` / `try_divide`.
* **Atomic file drops** (write to a temp folder, then `os.replace`) so Spark never reads half a file.
* **Idempotent steps**: re-running any step (Airflow retry) gives the same result.
* **Local mode only**: matches the course labs; on a cluster, change `master()` and the paths to HDFS/S3.

## 9. Troubleshooting

| Problem | Fix |
|---|---|
| `JAVA_HOME is not set` / `java: command not found` | install Java 17 or 21 and reopen the terminal (inside Airflow, start `airflow standalone` from a shell where `java -version` works) |
| `ModuleNotFoundError: numpy` | `pip install numpy` (Spark ML needs it) |
| Port 4040 busy | another Spark job is running; the UI moves to 4041, 4042 ... (see the line printed at start) |
| Streaming step is slow | it is CPU-bound (3 queries); give WSL more cores/RAM in `.wslconfig`, or run with `--interval 1 --days-per-file 7` for a faster demo |
| Airflow task fails | open the task log; the Spark error is printed there. Re-running is safe. |
| `Expected: order_id but found: Order ID` | harmless Spark note (explicit schema + header row); hidden by the log level |
