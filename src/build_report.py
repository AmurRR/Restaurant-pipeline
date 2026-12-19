import csv
import datetime as dt
import sys

import common as C


def read_csv(name):
    with open(C.BATCH_REPORTS / name, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def table(rows, cols, n=None):
    rows = rows[:n] if n else rows
    out = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for r in rows:
        out.append("| " + " | ".join(str(r[c]) for c in cols) + " |")
    return "\n".join(out)


def main():
    run_date = sys.argv[1] if len(sys.argv) > 1 else dt.date.today().isoformat()
    b = C.load_json(C.REPORTS / "batch_summary.json")
    m = C.load_json(C.REPORTS / "ml_metrics.json")
    s = C.load_json(C.REPORTS / "stream_summary.json")
    k = b["kpi"]

    cats = read_csv("02_category_summary.csv")
    items = read_csv("03_top_items.csv")
    quart = read_csv("07_customer_quartiles.csv")
    wk = read_csv("05_weekday_pattern.csv")
    best_day = max(wk, key=lambda r: float(r["avg_daily_revenue"]))
    res = m["results"]

    md = f"""# Restaurant Orders Pipeline - Run Report
Run date: **{run_date}**

## 1. Batch (Spark SQL) - history up to {b['split_date']}
* Raw rows: {b['raw_rows_total']} | history rows: {b['history_rows']} | kept after cleaning: **{b['rows_kept']}** | rejected: {b['rows_rejected']}
* Period: {k['first_day']} to {k['last_day']} | customers: {k['customers']} | orders: {k['orders']}
* Revenue: **{k['revenue']}** | average order value: {k['avg_order_value']}
* Best weekday by average daily revenue: **{best_day['weekday']}** ({best_day['avg_daily_revenue']})

**Revenue by category**

{table(cats, ['category', 'orders', 'revenue', 'revenue_share_pct', 'avg_order_value'])}

**Top 5 items by revenue**

{table(items, ['item', 'category', 'units', 'revenue'], 5)}

**Customers split into spend quartiles**

{table(quart, ['spend_quartile', 'customers', 'revenue', 'revenue_share_pct'])}

## 2. Machine learning (Spark ML) - predict order value before the quantity is known
Train rows: {m['train_rows']} | test rows: {m['test_rows']} | best model: **{m['best_model']}**

| Model | RMSE | MAE | R2 |
|---|---|---|---|
""" + "\n".join(f"| {name} | {v['rmse']} | {v['mae']} | {v['r2']} |" for name, v in res.items()) + f"""

## 3. Real-time (Structured Streaming) - orders from {s['stream_period'][0]} to {s['stream_period'][1]} replayed as a stream
* Orders processed: **{s['orders']}** in {s['micro_batches']} micro-batches | revenue: **{s['revenue']}**
* High-value orders flagged (>= {C.HIGH_VALUE_THRESHOLD}): **{s['high_value_orders']}**
* The saved ML model on data it never saw: MAE **{s['mae']}** vs {s['baseline_mae']} for the "always the mean" baseline

**Live revenue by category**

{table(s['revenue_by_category'], ['category', 'orders', 'revenue'])}

**Live top items**

{table(s['top_items'], ['item', 'category', 'orders', 'revenue'], 5)}

## 4. How the pieces connect
`raw CSV -> [Airflow] -> batch cleaning -> clean parquet + menu lookups -> ML training -> saved model -> streaming job (reuses cleaning + menu + model) -> this report`
"""
    C.REPORTS.mkdir(parents=True, exist_ok=True)
    out = C.REPORTS / "pipeline_report.md"
    out.write_text(md, encoding="utf-8")
    print("Report written:", out)


if __name__ == "__main__":
    main()
