import time

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import functions as F

import common as C

LABEL = "order_total"
CAT_COLS = ["category", "item", "payment_method", "day_of_week", "month"]
NUM_COLS = ["price", "is_weekend"]


def build_stages(final_estimator):
    indexer = StringIndexer(inputCols=CAT_COLS, outputCols=[c + "_idx" for c in CAT_COLS],
                            handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=[c + "_idx" for c in CAT_COLS],
                            outputCols=[c + "_vec" for c in CAT_COLS])
    assembler = VectorAssembler(inputCols=NUM_COLS + [c + "_vec" for c in CAT_COLS],
                                outputCol="features")
    return Pipeline(stages=[indexer, encoder, assembler, final_estimator])


def evaluate(pred_df, name, results):
    ev = RegressionEvaluator(labelCol=LABEL, predictionCol="prediction")
    m = {k: round(ev.evaluate(pred_df, {ev.metricName: k}), 4) for k in ("rmse", "mae", "r2")}
    results[name] = m
    print(f"{name:28s} RMSE = {m['rmse']:7.3f}   MAE = {m['mae']:7.3f}   R2 = {m['r2']:6.3f}")
    return m


def main():
    spark = C.get_spark("Restaurant-3-ML")
    t0 = time.time()

    data = (spark.read.parquet(str(C.CLEAN_DIR))
            .select(LABEL, *CAT_COLS, *NUM_COLS)
            .withColumn(LABEL, F.col(LABEL).cast("double"))
            .withColumn("price", F.col("price").cast("double"))
            .withColumn("is_weekend", F.col("is_weekend").cast("double")))
    train, test = data.randomSplit([0.8, 0.2], seed=42)
    train.cache(); test.cache()
    n_train, n_test = train.count(), test.count()
    print(f"Train rows: {n_train} | Test rows: {n_test}")

    results = {}
    print("\n=== Test-set results ===")

    train_mean = train.agg(F.avg(LABEL)).first()[0]
    base = test.withColumn("prediction", F.lit(train_mean))
    evaluate(base, "Baseline (always the mean)", results)

    lr_pipe = build_stages(LinearRegression(featuresCol="features", labelCol=LABEL))
    lr_model = lr_pipe.fit(train)
    lr_pred = lr_model.transform(test).withColumn("prediction", F.greatest(F.col("prediction"), F.lit(0.0)))
    evaluate(lr_pred, "Linear Regression", results)

    rf = RandomForestRegressor(featuresCol="features", labelCol=LABEL, numTrees=20, maxDepth=6, seed=42)
    rf_pipe = build_stages(rf)
    rf_model = rf_pipe.fit(train)
    evaluate(rf_model.transform(test), "Random Forest (20 trees)", results)

    grid = (ParamGridBuilder().addGrid(rf.maxDepth, [4, 6, 8]).addGrid(rf.numTrees, [20, 40]).build())
    cv = CrossValidator(estimator=rf_pipe, estimatorParamMaps=grid, numFolds=3, seed=42,
                        evaluator=RegressionEvaluator(labelCol=LABEL, metricName="rmse"))
    cv_model = cv.fit(train)
    best_rf = cv_model.bestModel
    best_params = {"maxDepth": best_rf.stages[-1].getOrDefault("maxDepth"),
                   "numTrees": best_rf.stages[-1].getOrDefault("numTrees")}
    print("Best Random Forest settings found by cross-validation:", best_params)
    evaluate(best_rf.transform(test), "Random Forest (tuned, CV)", results)

    candidates = {"Linear Regression": lr_model, "Random Forest (tuned, CV)": best_rf}
    winner_name = min(candidates, key=lambda k: results[k]["rmse"])
    winner = candidates[winner_name]
    winner.write().overwrite().save(str(C.MODEL_DIR))
    print(f"\nSaved the best model -> {winner_name}  ({C.MODEL_DIR})")

    from pyspark.ml import PipelineModel
    loaded = PipelineModel.load(str(C.MODEL_DIR))
    new_orders = spark.createDataFrame(
        [("Main Dishes", "Steak", "Credit Card", 6, 12, 20.0, 0.0),
         ("Drinks", "Water", "Cash", 2, 5, 1.0, 0.0),
         ("Desserts", "Ice Cream", "Digital Wallet", 7, 8, 5.0, 1.0)],
        schema="category string, item string, payment_method string, day_of_week int, month int, "
               "price double, is_weekend double")
    print("\nPredictions for 3 new orders (quantity not known yet):")
    demo = loaded.transform(new_orders).select("category", "item", "price",
                                               F.round("prediction", 2).alias("predicted_order_total"))
    demo.show(truncate=False)

    C.save_json({
        "problem": "predict order_total before the quantity is known",
        "label": LABEL, "features": NUM_COLS + CAT_COLS,
        "train_rows": n_train, "test_rows": n_test, "train_mean": train_mean,
        "results": results, "best_model": winner_name, "best_rf_params": best_params,
        "cv_avg_rmse_per_setting": [round(x, 4) for x in cv_model.avgMetrics],
        "example_predictions": [r.asDict() for r in demo.collect()],
        "seconds": round(time.time() - t0, 1),
    }, C.REPORTS / "ml_metrics.json")
    print(f"ML job finished in {time.time() - t0:.1f}s")
    C.hold_ui(spark)
    spark.stop()


if __name__ == "__main__":
    main()
