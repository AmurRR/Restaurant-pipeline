import time

from pyspark.sql import functions as F

import common as C


def main():
    spark = C.get_spark("Restaurant-1-Batch")
    t0 = time.time()

    raw = (spark.read.option("header", True).schema(C.RAW_SCHEMA).csv(str(C.RAW_CSV)))
    total_raw = raw.count()
    hist = raw.filter(F.col("order_date") < C.SPLIT_DATE).dropDuplicates(["order_id"]).cache()
    n_hist = hist.count()
    print(f"Raw rows: {total_raw} | history rows (before {C.SPLIT_DATE}): {n_hist} "
          f"| held back for the live stream: {total_raw - n_hist}")

    complete = hist.filter(F.col("item").isNotNull() & F.col("category").isNotNull()
                           & F.col("price").isNotNull())
    menu = (complete.groupBy("item")
            .agg(F.first("category").alias("category"), F.max("price").alias("price"),
                 F.countDistinct("price").alias("n_prices")))
    bad = menu.filter("n_prices > 1").count()
    print("Items with more than one price (should be 0):", bad)
    menu = menu.drop("n_prices").cache()
    cp_lookup = (menu.groupBy("category", "price")
                 .agg(F.count("*").alias("n_items"), F.first("item").alias("item"))
                 .filter("n_items = 1").drop("n_items").cache())
    menu.write.mode("overwrite").parquet(str(C.MENU_DIR))
    cp_lookup.write.mode("overwrite").parquet(str(C.CP_LOOKUP_DIR))
    print(f"Menu: {menu.count()} items | (category, price) pairs that identify one item: {cp_lookup.count()}")

    cleaned = C.clean_orders(hist, menu, cp_lookup).cache()
    valid = cleaned.filter("is_valid").cache()
    n_valid = valid.count()
    n_rejected = n_hist - n_valid

    def null_counts(df, cols):
        row = df.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in cols]).first()
        return {c: row[c] for c in cols}

    raw_cols = [f.name for f in C.RAW_SCHEMA.fields]
    nulls_before = null_counts(hist, raw_cols)
    nulls_after = null_counts(valid, ["item", "price", "quantity", "order_total", "payment_method"])
    unknown_item = valid.filter("item = 'Unknown'").count()
    unknown_pay = valid.filter("payment_method = 'Unknown'").count()
    print("\n=== Data quality ===")
    print("Nulls BEFORE cleaning:", nulls_before)
    print("Nulls AFTER  cleaning:", nulls_after, "| item='Unknown':", unknown_item,
          "| payment='Unknown':", unknown_pay)
    print(f"Rows kept: {n_valid} | rejected (cannot be recovered): {n_rejected} "
          f"({100 * n_rejected / n_hist:.1f}%)")

    valid.write.mode("overwrite").partitionBy("year", "month").parquet(str(C.CLEAN_DIR))
    clean = spark.read.parquet(str(C.CLEAN_DIR))
    print("\nPartition pruning demo - the plan only reads the folder year=2023/month=3:")
    clean.filter("year = 2023 AND month = 3").explain()

    clean.cache()
    clean.createOrReplaceTempView("orders")

    queries = {
        "01_monthly_revenue": """
            SELECT year, month, COUNT(*) AS orders,
                   ROUND(SUM(order_total), 2) AS revenue,
                   ROUND(AVG(order_total), 2) AS avg_order_value,
                   ROUND(100 * (SUM(order_total) - LAG(SUM(order_total)) OVER (ORDER BY year, month))
                         / LAG(SUM(order_total)) OVER (ORDER BY year, month), 1) AS mom_growth_pct
            FROM orders GROUP BY year, month ORDER BY year, month""",
        "02_category_summary": """
            SELECT category, COUNT(*) AS orders, CAST(SUM(quantity) AS INT) AS units,
                   ROUND(SUM(order_total), 2) AS revenue,
                   ROUND(100 * SUM(order_total) / SUM(SUM(order_total)) OVER (), 1) AS revenue_share_pct,
                   ROUND(AVG(order_total), 2) AS avg_order_value
            FROM orders GROUP BY category ORDER BY revenue DESC""",
        "03_top_items": """
            SELECT item, category, COUNT(*) AS orders, CAST(SUM(quantity) AS INT) AS units,
                   ROUND(SUM(order_total), 2) AS revenue
            FROM orders WHERE item <> 'Unknown'
            GROUP BY item, category ORDER BY revenue DESC LIMIT 10""",
        "04_top3_items_per_category": """
            SELECT category, item, revenue, rank_in_category FROM (
                SELECT category, item, ROUND(SUM(order_total), 2) AS revenue,
                       RANK() OVER (PARTITION BY category ORDER BY SUM(order_total) DESC) AS rank_in_category
                FROM orders WHERE item <> 'Unknown' GROUP BY category, item)
            WHERE rank_in_category <= 3 ORDER BY category, rank_in_category""",
        "05_weekday_pattern": """
            WITH daily AS (
                SELECT order_date, day_of_week, weekday, SUM(order_total) AS revenue, COUNT(*) AS orders
                FROM orders GROUP BY order_date, day_of_week, weekday)
            SELECT day_of_week, weekday, ROUND(AVG(revenue), 2) AS avg_daily_revenue,
                   ROUND(AVG(orders), 1) AS avg_daily_orders
            FROM daily GROUP BY day_of_week, weekday ORDER BY day_of_week""",
        "06_payment_methods": """
            SELECT payment_method, COUNT(*) AS orders, ROUND(SUM(order_total), 2) AS revenue,
                   ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS orders_share_pct
            FROM orders GROUP BY payment_method ORDER BY orders DESC""",
        "07_customer_quartiles": """
            WITH cust AS (
                SELECT customer_id, COUNT(*) AS orders, SUM(order_total) AS spent FROM orders GROUP BY customer_id),
            ranked AS (SELECT *, NTILE(4) OVER (ORDER BY spent DESC) AS spend_quartile FROM cust)
            SELECT spend_quartile, COUNT(*) AS customers, ROUND(SUM(spent), 2) AS revenue,
                   ROUND(100 * SUM(spent) / SUM(SUM(spent)) OVER (), 1) AS revenue_share_pct,
                   ROUND(AVG(orders), 1) AS avg_orders_per_customer
            FROM ranked GROUP BY spend_quartile ORDER BY spend_quartile""",
        "08_top10_customers": """
            SELECT customer_id, COUNT(*) AS orders, ROUND(SUM(order_total), 2) AS total_spent,
                   ROUND(AVG(order_total), 2) AS avg_order_value, MAX(order_date) AS last_order
            FROM orders GROUP BY customer_id ORDER BY total_spent DESC LIMIT 10""",
        "09_year_over_year_jan_oct": """
            SELECT month, ROUND(r2022, 2) AS revenue_2022, ROUND(r2023, 2) AS revenue_2023,
                   ROUND(100 * (r2023 - r2022) / r2022, 1) AS yoy_growth_pct
            FROM (SELECT month,
                         SUM(CASE WHEN year = 2022 THEN order_total END) AS r2022,
                         SUM(CASE WHEN year = 2023 THEN order_total END) AS r2023
                  FROM orders WHERE month <= 10 GROUP BY month) ORDER BY month""",
        "10_order_value_buckets": """
            SELECT CASE WHEN order_total < 10 THEN '1) under 10'
                        WHEN order_total < 25 THEN '2) 10 - 24.99'
                        WHEN order_total < 60 THEN '3) 25 - 59.99'
                        ELSE '4) 60 and above (high value)' END AS order_value,
                   COUNT(*) AS orders, ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS orders_share_pct,
                   ROUND(SUM(order_total), 2) AS revenue
            FROM orders GROUP BY 1 ORDER BY 1""",
    }
    for name, sql in queries.items():
        res = spark.sql(sql)
        print(f"\n--- {name} ---")
        res.show(15, truncate=False)
        C.save_rows_csv(res.collect(), C.BATCH_REPORTS / f"{name}.csv")

    kpi = spark.sql("SELECT COUNT(*) AS orders, ROUND(SUM(order_total),2) AS revenue, "
                    "ROUND(AVG(order_total),2) AS avg_order_value, COUNT(DISTINCT customer_id) AS customers, "
                    "MIN(order_date) AS first_day, MAX(order_date) AS last_day FROM orders").first().asDict()

    C.save_json({
        "raw_rows_total": total_raw, "history_rows": n_hist, "stream_rows_held_back": total_raw - n_hist,
        "rows_kept": n_valid, "rows_rejected": n_rejected,
        "nulls_before": nulls_before, "nulls_after": nulls_after,
        "item_unknown_after_cleaning": unknown_item, "payment_unknown_after_cleaning": unknown_pay,
        "kpi": kpi, "split_date": C.SPLIT_DATE, "seconds": round(time.time() - t0, 1),
    }, C.REPORTS / "batch_summary.json")
    print(f"\nBatch job finished in {time.time() - t0:.1f}s. Outputs are in {C.OUT}")
    C.hold_ui(spark)
    spark.stop()


if __name__ == "__main__":
    main()
