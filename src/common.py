import csv
import json
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

ROOT = Path(os.environ.get("RESTAURANT_PROJECT_DIR", Path(__file__).resolve().parents[1])).resolve()
RAW_CSV = ROOT / "data" / "raw" / "restaurant_sales_data.csv"

OUT = ROOT / "output"
CLEAN_DIR = OUT / "clean_orders"
MENU_DIR = OUT / "menu"
CP_LOOKUP_DIR = OUT / "category_price_lookup"
MODEL_DIR = OUT / "model"
REPORTS = OUT / "reports"
BATCH_REPORTS = REPORTS / "batch"

STREAM_TMP = OUT / "stream_tmp"
STREAM_INPUT = OUT / "stream_input"
STREAM_RESULTS = OUT / "stream_results"
CHECKPOINTS = OUT / "checkpoints"

SPLIT_DATE = "2023-11-01"
HIGH_VALUE_THRESHOLD = 60.0

RAW_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("item", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("quantity", T.DoubleType()),
    T.StructField("order_total", T.DoubleType()),
    T.StructField("order_date", T.StringType()),
    T.StructField("payment_method", T.StringType()),
])

CLEAN_COLUMNS = ["order_id", "customer_id", "order_date", "event_time", "year", "month",
                 "day_of_week", "weekday", "is_weekend", "category", "item", "price",
                 "quantity", "order_total", "payment_method", "is_valid"]


def get_spark(app_name: str) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (SparkSession.builder
             .appName(app_name)
             .master("local[*]")
             .config("spark.driver.host", "127.0.0.1")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.driver.memory", "2g")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def hold_ui(spark, seconds=None):
    import time
    seconds = int(os.environ.get("SPARK_UI_HOLD", "0")) if seconds is None else seconds
    if seconds > 0:
        print(f"\nSpark UI stays open for {seconds}s -> {spark.sparkContext.uiWebUrl}  (Ctrl+C to leave early)")
        try:
            time.sleep(seconds)
        except KeyboardInterrupt:
            pass


def clean_orders(raw, menu, cp_lookup):
    d = raw
    for c in ["order_id", "customer_id", "category", "item", "payment_method", "order_date"]:
        d = d.withColumn(c, F.nullif(F.trim(F.col(c)), F.lit("")))

    d = d.withColumn("order_date",
                     F.try_to_timestamp(F.col("order_date"), F.lit("yyyy-MM-dd")).cast("date"))

    menu_prices = F.broadcast(menu.select("item", F.col("price").alias("menu_price")))
    d = d.join(menu_prices, "item", "left")
    d = d.withColumn("price", F.coalesce(F.col("price"), F.col("menu_price"),
                                         F.round(F.try_divide(F.col("order_total"), F.col("quantity")), 2)))
    d = d.drop("menu_price")
    d = d.withColumn("quantity", F.coalesce(F.col("quantity"),
                                            F.round(F.try_divide(F.col("order_total"), F.col("price")))))
    d = d.withColumn("order_total", F.coalesce(F.col("order_total"),
                                               F.round(F.col("price") * F.col("quantity"), 2)))

    by_price = F.broadcast(cp_lookup.select("category", "price", F.col("item").alias("item_from_price")))
    d = d.join(by_price, ["category", "price"], "left")
    d = d.withColumn("item", F.coalesce(F.col("item"), F.col("item_from_price"), F.lit("Unknown")))
    d = d.drop("item_from_price")
    d = d.withColumn("payment_method", F.coalesce(F.col("payment_method"), F.lit("Unknown")))

    d = (d.withColumn("event_time", F.col("order_date").cast("timestamp"))
          .withColumn("year", F.year("order_date"))
          .withColumn("month", F.month("order_date"))
          .withColumn("day_of_week", F.dayofweek("order_date"))
          .withColumn("weekday", F.date_format("order_date", "E"))
          .withColumn("is_weekend", F.when(F.col("day_of_week").isin(1, 7), 1).otherwise(0)))

    ok = (F.col("order_id").isNotNull() & F.col("customer_id").isNotNull()
          & F.col("order_date").isNotNull() & F.col("category").isNotNull()
          & (F.col("price") > 0) & F.col("quantity").between(1, 100) & (F.col("order_total") > 0)
          & (F.abs(F.col("order_total") - F.col("price") * F.col("quantity")) < 0.01))
    d = d.withColumn("is_valid", F.coalesce(ok, F.lit(False)))
    return d.select(*CLEAN_COLUMNS)


def save_rows_csv(rows, path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [r.asDict() for r in rows]
    with open(path, "w", newline="", encoding="utf-8") as f:
        if rows:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            w.writeheader()
            w.writerows(rows)


def save_json(obj, path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, default=str)


def load_json(path: Path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)
