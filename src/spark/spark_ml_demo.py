"""
GeoPulse - Spark ML experiment: next-day AQI forecasting (pyspark.ml).

Target   : AQI of the same city on calendar day t+1 (horizon = 1 day).
Features : values known at the end of day t only -
           AQI(t), AQI(t-1), AQI(t-2), AQI(t-7) (calendar-exact self-joins, not row lags),
           7-day trailing mean AQI over [t-6, t], PM2.5/PM10/NO2/SO2/CO/O3 at t,
           month and day-of-week of t, and the city (one-hot).
Split    : chronological - train t < 2019-01-01, test t >= 2019-01-01. No shuffling.
Leakage  : no future values in features; the median Imputer is fitted on the
           training split only (inside the Pipeline).
Models   : persistence baseline (AQI(t+1) = AQI(t)), LinearRegression,
           RandomForestRegressor, GBTRegressor. Metrics: MAE, RMSE, R².

Run: docker compose exec spark spark-submit src/spark/spark_ml_demo.py
     (or .\\scripts\\run_spark_jobs.ps1 ml)
Outputs: outputs/reports/spark_ml_metrics.json, outputs/tables/spark_ml_predictions.csv
"""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config
from src.spark.common import RunReport, get_spark

SPLIT_DATE = "2019-01-01"
LAGS = (1, 2, 7)
POLLUTANT_FEATURES = ["PM2.5", "PM10", "NO2", "SO2", "CO", "O3"]


def build_features(spark, source=None):
    """Feature table; `source` defaults to the cleaned city_day Parquet (a DataFrame may be passed for tests)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    source = source if source is not None else spark.read.parquet(str(config.CITY_DAY_PARQUET))
    base = (source
            .select("City", F.to_date("Date").alias("d"), "AQI",
                    *[F.col(f"`{p}`").alias(p.replace(".", "")) for p in POLLUTANT_FEATURES]))
    aqi = base.select("City", "d", "AQI")

    df = base.alias("b")
    # target: AQI on the next calendar day
    nxt = aqi.select("City", F.date_sub("d", 1).alias("d"), F.col("AQI").alias("target"))
    df = df.join(nxt, ["City", "d"], "left")
    # calendar-exact lags
    for k in LAGS:
        lag = aqi.select("City", F.date_add("d", k).alias("d"), F.col("AQI").alias(f"aqi_lag{k}"))
        df = df.join(lag, ["City", "d"], "left")
    # 7-day trailing mean over [t-6, t] (past and present only)
    w = (Window.partitionBy("City").orderBy(F.col("d").cast("timestamp").cast("long"))
         .rangeBetween(-6 * 86400, 0))
    df = (df.withColumn("aqi_roll7", F.avg("AQI").over(w))
            .withColumn("month", F.month("d").cast("double"))
            .withColumn("dow", F.dayofweek("d").cast("double"))
            .withColumn("target_date", F.date_add("d", 1)))
    # rows usable for supervised learning + the persistence baseline
    return df.where(F.col("target").isNotNull() & F.col("AQI").isNotNull())


def evaluate(pred_df, label="target", prediction="prediction") -> dict:
    from pyspark.ml.evaluation import RegressionEvaluator

    out = {}
    for metric in ("mae", "rmse", "r2"):
        ev = RegressionEvaluator(labelCol=label, predictionCol=prediction, metricName=metric)
        out[metric] = round(float(ev.evaluate(pred_df)), 4)
    return out


def main() -> None:
    with RunReport("spark_ml_metrics", "Spark ML next-day AQI") as report:
        from pyspark.ml import Pipeline
        from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler
        from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
        from pyspark.sql import functions as F

        spark = get_spark("GeoPulse-ML")
        report.data.update(engine=f"Apache Spark {spark.version}", library="pyspark.ml",
                           target="AQI(t+1) - next-day daily AQI per city", horizon_days=1,
                           split_date=SPLIT_DATE)
        data = build_features(spark).cache()
        train = data.where(F.col("d") < F.lit(SPLIT_DATE)).cache()
        test = data.where(F.col("d") >= F.lit(SPLIT_DATE)).cache()

        def period(df):
            r = df.agg(F.min("d").alias("a"), F.max("d").alias("b"), F.count("*").alias("n"),
                       F.countDistinct("City").alias("c")).first()
            return {"start": str(r["a"]), "end": str(r["b"]), "rows": int(r["n"]), "cities": int(r["c"])}

        report.data["train_period"], report.data["test_period"] = period(train), period(test)
        print("train:", report.data["train_period"], "\ntest: ", report.data["test_period"])
        train_cities = {r["City"] for r in train.select("City").distinct().collect()}
        test_cities = {r["City"] for r in test.select("City").distinct().collect()}
        unseen = sorted(test_cities - train_cities)
        report.data["test_cities_without_training_history"] = unseen

        numeric = (["AQI"] + [f"aqi_lag{k}" for k in LAGS] + ["aqi_roll7"]
                   + [p.replace(".", "") for p in POLLUTANT_FEATURES] + ["month", "dow"])
        imputed = [f"{c}_imp" for c in numeric]
        stages = [
            Imputer(inputCols=numeric, outputCols=imputed, strategy="median"),
            StringIndexer(inputCol="City", outputCol="city_idx", handleInvalid="keep"),
            OneHotEncoder(inputCols=["city_idx"], outputCols=["city_ohe"], handleInvalid="keep"),
            VectorAssembler(inputCols=imputed + ["city_ohe"], outputCol="features"),
        ]
        report.data["features"] = numeric + ["City (one-hot)"]

        models = {
            "LinearRegression": LinearRegression(labelCol="target", regParam=0.1, elasticNetParam=0.0),
            "RandomForest": RandomForestRegressor(labelCol="target", numTrees=120, maxDepth=10, seed=42),
            "GBT": GBTRegressor(labelCol="target", maxIter=80, maxDepth=5, stepSize=0.1, seed=42),
        }
        results = {"Persistence baseline": evaluate(test.withColumn("prediction", F.col("AQI")))}
        preds = test.select("City", "d", "target_date", "AQI", "target").withColumnRenamed("AQI", "aqi_t")
        importances = {}
        for name, est in models.items():
            fitted = Pipeline(stages=stages + [est]).fit(train)
            scored = fitted.transform(test)
            results[name] = evaluate(scored)
            print(f"{name:<22} {results[name]}")
            preds = preds.join(scored.select("City", "d", F.col("prediction").alias(f"pred_{name}")),
                               ["City", "d"])
            model = fitted.stages[-1]
            if hasattr(model, "featureImportances"):
                vec = model.featureImportances.toArray()
                names = imputed + [f"city_{i}" for i in range(len(vec) - len(imputed))]
                agg = {n.replace("_imp", ""): float(v) for n, v in zip(names, vec) if not n.startswith("city_")}
                agg["City (one-hot, total)"] = float(sum(v for n, v in zip(names, vec) if n.startswith("city_")))
                importances[name] = dict(sorted(((k, round(v, 4)) for k, v in agg.items()),
                                                key=lambda kv: -kv[1]))
        print(f"{'Persistence baseline':<22} {results['Persistence baseline']}")

        learned = {k: v for k, v in results.items() if k != "Persistence baseline"}
        best = min(learned, key=lambda k: learned[k]["mae"])
        base_mae = results["Persistence baseline"]["mae"]
        pdf = preds.orderBy("City", "d").toPandas()
        pdf["residual_best"] = pdf["target"] - pdf[f"pred_{best}"]
        per_city = (pdf.assign(err=pdf["residual_best"].abs(), base_err=(pdf["target"] - pdf["aqi_t"]).abs())
                    .groupby("City").agg(n=("err", "size"), mae_best=("err", "mean"), mae_baseline=("base_err", "mean"))
                    .round(2).reset_index().to_dict("records"))
        out_csv = config.TABLES_DIR / "spark_ml_predictions.csv"
        pdf.rename(columns={"d": "date_t", "target": "actual_aqi_t1", "aqi_t": "baseline_aqi_t"}).to_csv(
            out_csv, index=False)

        report.data.update(
            models=results, best_model=best,
            mae_improvement_vs_baseline_pct=round(100 * (base_mae - results[best]["mae"]) / base_mae, 2),
            feature_importances=importances, per_city=per_city, outputs=[config.rel(out_csv)],
            limitations=[
                "Historical test-set evaluation (2019-01 to 2020-06); not a guaranteed real-world forecast.",
                "Horizon is one day and uses same-day observations; skill degrades for longer horizons.",
                "No meteorological drivers (wind, temperature, humidity, boundary-layer height) are available "
                "in the dataset, and these dominate day-to-day AQI changes.",
                "The test period contains the 2020 COVID-19 lockdown, a regime shift absent from training data.",
                "City AQI is the CPCB-computed index from the dataset; some cities (e.g. Ahmedabad) show "
                "anomalously high CO readings that inflate AQI.",
                "Cities with short histories contribute few training rows; per-city errors vary widely.",
                f"{len(unseen)} test cities have no rows before {SPLIT_DATE} ({', '.join(unseen) or 'none'}); "
                "the model sees them only through the shared numeric features.",
                f"Model selection by lowest test MAE ({best}); the ranking differs for RMSE/R², so both are reported.",
            ],
        )
        print(f"best model: {best}  ({report.data['mae_improvement_vs_baseline_pct']}% lower MAE than persistence)")
        spark.stop()


if __name__ == "__main__":
    main()
