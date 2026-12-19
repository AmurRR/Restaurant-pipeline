import argparse
import shutil
import threading
import time

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

import common as C
import stream_producer


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=float, default=2.0, help="seconds between files sent by the producer")
    ap.add_argument("--days-per-file", type=int, default=3)
    ap.add_argument("--no-producer", action="store_true",
                    help="do not start the producer; run stream_producer.py yourself in another terminal")
    ap.add_argument("--duration", type=int, default=0,
                    help="with --no-producer: stop after N seconds (0 = until Ctrl+C)")
    ap.add_argument("--hold", type=int, default=0,
                    help="keep the Spark UI open N seconds after finishing (or set env SPARK_UI_HOLD)")
    args = ap.parse_args()

    for d in (C.STREAM_RESULTS, C.CHECKPOINTS, C.STREAM_INPUT, C.STREAM_TMP):
        shutil.rmtree(d, ignore_errors=True)
    C.STREAM_INPUT.mkdir(parents=True, exist_ok=True)

    spark = C.get_spark("Restaurant-2-Streaming")
    print("Spark UI (open it NOW):", spark.sparkContext.uiWebUrl, " -> tab 'Structured Streaming'")
    menu = spark.read.parquet(str(C.MENU_DIR))
    cp_lookup = spark.read.parquet(str(C.CP_LOOKUP_DIR))
    model = PipelineModel.load(str(C.MODEL_DIR))

    def clean_stream():
        raw = (spark.readStream.schema(C.RAW_SCHEMA).option("header", True)
               .option("maxFilesPerTrigger", 1)
               .csv(str(C.STREAM_INPUT)))
        cleaned = C.clean_orders(raw, menu, cp_lookup).filter("is_valid")
        return (cleaned.withWatermark("event_time", "1 day")
                .dropDuplicates(["order_id", "event_time"]))

    trigger = {"processingTime": "2 seconds"}

    scored = (model.transform(clean_stream())
              .withColumn("predicted_total", F.round(F.greatest(F.col("prediction"), F.lit(0.0)), 2))
              .withColumn("abs_error", F.round(F.abs(F.col("order_total") - F.col("predicted_total")), 2))
              .withColumn("high_value", (F.col("order_total") >= C.HIGH_VALUE_THRESHOLD).cast("int"))
              .select("order_id", "customer_id", "order_date", "category", "item", "price", "quantity",
                      "order_total", "predicted_total", "abs_error", "high_value", "payment_method"))

    def on_scored(df, batch_id):
        if df.isEmpty():
            return
        df.write.mode("append").parquet(str(C.STREAM_RESULTS / "scored_orders"))
        n = df.count()
        alerts = df.filter("high_value = 1").count()
        print(f"[batch {batch_id:>3}] Q1 {n:>4} new orders scored | high-value alerts: {alerts}")

    q1 = (scored.writeStream.queryName("scored_orders").outputMode("append").trigger(**trigger)
          .option("checkpointLocation", str(C.CHECKPOINTS / "scored_orders"))
          .foreachBatch(on_scored).start())

    daily = (clean_stream()
             .groupBy(F.window("event_time", "1 day").alias("w"), "category")
             .agg(F.count("*").alias("orders"), F.round(F.sum("order_total"), 2).alias("revenue")))

    def on_daily(df, batch_id):
        if df.isEmpty():
            return
        out = (df.select(F.col("w.start").cast("date").alias("day"), "category", "orders", "revenue")
               .withColumn("batch_id", F.lit(batch_id)))
        out.write.mode("append").parquet(str(C.STREAM_RESULTS / "daily_category_revenue"))
        print(f"[batch {batch_id:>3}] Q2 {out.count():>4} (day, category) windows updated")

    q2 = (daily.writeStream.queryName("daily_category_revenue").outputMode("update").trigger(**trigger)
          .option("checkpointLocation", str(C.CHECKPOINTS / "daily_category_revenue"))
          .foreachBatch(on_daily).start())

    items = (clean_stream().groupBy("category", "item")
             .agg(F.count("*").alias("orders"), F.round(F.sum("order_total"), 2).alias("revenue")))

    def on_items(df, batch_id):
        top = df.orderBy(F.desc("revenue"))
        top.write.mode("overwrite").parquet(str(C.STREAM_RESULTS / "item_leaderboard"))
        best = top.first()
        if best is not None:
            print(f"[batch {batch_id:>3}] Q3 leader so far: {best['item']} ({best['revenue']})")

    q3 = (items.writeStream.queryName("item_leaderboard").outputMode("complete").trigger(**trigger)
          .option("checkpointLocation", str(C.CHECKPOINTS / "item_leaderboard"))
          .foreachBatch(on_items).start())

    queries = [q1, q2, q3]

    if not args.no_producer:
        t = threading.Thread(target=stream_producer.run, daemon=True,
                             kwargs={"interval": args.interval, "days_per_file": args.days_per_file})
        t.start()
        t.join()
        for q in queries:
            q.processAllAvailable()
    else:
        print("Waiting for files in", C.STREAM_INPUT, "(start stream_producer.py in another terminal)")
        try:
            end = time.time() + args.duration if args.duration else None
            while all(q.isActive for q in queries) and (end is None or time.time() < end):
                time.sleep(1)
        except KeyboardInterrupt:
            print("Stopping ...")
        for q in queries:
            q.processAllAvailable()

    progress = {q.name: [p for p in q.recentProgress] for q in queries}
    for q in queries:
        if q.exception() is not None:
            raise RuntimeError(f"streaming query {q.name} failed: {q.exception()}")
    for q in queries:
        q.stop()

    scored_df = spark.read.parquet(str(C.STREAM_RESULTS / "scored_orders"))
    ml = C.load_json(C.REPORTS / "ml_metrics.json")
    s = scored_df.agg(
        F.count("*").alias("orders"), F.round(F.sum("order_total"), 2).alias("revenue"),
        F.round(F.avg("abs_error"), 3).alias("mae"),
        F.round(F.sqrt(F.avg(F.pow(F.col("order_total") - F.col("predicted_total"), F.lit(2)))), 3).alias("rmse"),
        F.round(F.avg(F.abs(F.col("order_total") - F.lit(ml["train_mean"]))), 3).alias("baseline_mae"),
        F.sum("high_value").alias("high_value_orders")).first().asDict()

    daily_all = spark.read.parquet(str(C.STREAM_RESULTS / "daily_category_revenue"))
    by_day = (daily_all.groupBy("day").agg(F.sum("orders").alias("orders"), F.round(F.sum("revenue"), 2).alias("revenue"))
              .orderBy("day"))
    by_cat = (daily_all.groupBy("category").agg(F.sum("orders").alias("orders"), F.round(F.sum("revenue"), 2).alias("revenue"))
              .orderBy(F.desc("revenue")))
    leaderboard = spark.read.parquet(str(C.STREAM_RESULTS / "item_leaderboard")).orderBy(F.desc("revenue"))
    alerts = (scored_df.filter("high_value = 1").orderBy(F.desc("order_total"))
              .select("order_id", "order_date", "item", "quantity", "order_total", "predicted_total").limit(5))

    print("\n=== LIVE RESULTS (final) ===")
    print("Revenue per category:"); by_cat.show(truncate=False)
    print("Top 5 items:"); leaderboard.show(5, truncate=False)
    print("Biggest orders (high-value alerts):"); alerts.show(truncate=False)
    print(f"Orders processed: {s['orders']} | revenue: {s['revenue']} | model MAE on unseen live data: {s['mae']} "
          f"(always-predict-the-mean MAE: {s['baseline_mae']})")

    by_batch = {}
    for p in progress["scored_orders"]:
        if p.get("numInputRows", 0) > 0:
            by_batch[p["batchId"]] = p
    q1_progress = list(by_batch.values())
    print("Micro-batches that processed data:", sorted(by_batch))
    C.save_json({
        **s,
        "micro_batches": len(q1_progress),
        "avg_rows_per_second": round(sum(p.get("processedRowsPerSecond", 0) or 0 for p in q1_progress)
                                     / max(len(q1_progress), 1), 1),
        "revenue_by_category": [r.asDict() for r in by_cat.collect()],
        "revenue_by_day": [r.asDict() for r in by_day.collect()],
        "top_items": [r.asDict() for r in leaderboard.limit(10).collect()],
        "biggest_orders": [r.asDict() for r in alerts.collect()],
        "stream_period": [str(by_day.first()["day"]), str(by_day.orderBy(F.desc("day")).first()["day"])],
    }, C.REPORTS / "stream_summary.json")

    C.hold_ui(spark, args.hold or None)
    spark.stop()


if __name__ == "__main__":
    main()
