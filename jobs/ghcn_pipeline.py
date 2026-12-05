"""GHCN-Daily climate analytics pipeline on Spark.

Stages (run in order, each one materialises its output so it can be timed alone):
  etl       raw CSV.gz (all years)  -> Parquet lake partitioned by element/year
  profile   row / station counts of the lake
  format    same query on CSV.gz vs Parquet
  normals   1991-2020 monthly normals + p90 per station/element
  anomaly   daily anomalies -> station-year means -> gridded global & Vietnam series
  trend     per-station OLS warming trend 1975-2025 (applyInPandas)
  heatwave  heatwave detection (gaps-and-islands with window functions)
  models    one next-day TMAX forecast model per station, trained in parallel
  kmeans    climate-zone clustering of stations with MLlib KMeans
"""
import argparse
import json
import math
import os
import shutil
import socket
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql import Observation, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

ALL_STAGES = ["etl", "profile", "format", "normals", "anomaly", "trend", "heatwave", "models", "kmeans"]

RAW_SCHEMA = T.StructType(
    [
        T.StructField("id", T.StringType()),
        T.StructField("date", T.StringType()),
        T.StructField("element", T.StringType()),
        T.StructField("value", T.IntegerType()),
        T.StructField("mflag", T.StringType()),
        T.StructField("qflag", T.StringType()),
        T.StructField("sflag", T.StringType()),
        T.StructField("obstime", T.StringType()),
    ]
)


# --------------------------------------------------------------------------- utils
def du(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total


class Bench:
    def __init__(self, spark, args):
        self.spark, self.args = spark, args
        sc = spark.sparkContext
        self.doc = {
            "run_id": args.run_id,
            "app_id": sc.applicationId,
            "started_utc": datetime.now(timezone.utc).isoformat(),
            "executors": int(sc.getConf().get("spark.executor.instances", "0")),
            "executor_cores": int(sc.getConf().get("spark.executor.cores", "1")),
            "executor_memory": sc.getConf().get("spark.executor.memory", ""),
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "spark_version": spark.version,
            "driver_host": socket.gethostname(),
            "stages": [],
        }
        self.doc["total_cores"] = self.doc["executors"] * self.doc["executor_cores"]
        os.makedirs(args.out, exist_ok=True)

    def flush(self):
        with open(os.path.join(self.args.out, "metrics.json"), "w") as f:
            json.dump(self.doc, f, indent=2, default=str)

    @contextmanager
    def stage(self, name):
        rec = {"stage": name}
        self.spark.sparkContext.setJobGroup(name, name)
        print(f"=== stage {name} start", flush=True)
        t0 = time.perf_counter()
        yield rec
        rec["seconds"] = round(time.perf_counter() - t0, 2)
        print(f"=== stage {name} done in {rec['seconds']}s  {rec}", flush=True)
        self.doc["stages"].append(rec)
        self.flush()


def export(df, out, name):
    """Write a small result table as CSV for charts/report."""
    path = os.path.join(out, "export")
    os.makedirs(path, exist_ok=True)
    pdf = df.toPandas()
    pdf.to_csv(os.path.join(path, f"{name}.csv"), index=False)
    return len(pdf)


def lake(spark, a, elements, y0, y1):
    return spark.read.parquet(a.lake).filter(F.col("element").isin(elements) & F.col("year").between(y0, y1))


def stations(spark, a):
    t = spark.read.text(f"{a.raw}/ghcnd-stations.txt")
    return t.select(
        F.substring("value", 1, 11).alias("station"),
        F.trim(F.substring("value", 13, 8)).cast("double").alias("lat"),
        F.trim(F.substring("value", 22, 9)).cast("double").alias("lon"),
        F.trim(F.substring("value", 32, 6)).cast("double").alias("elev"),
        F.trim(F.substring("value", 42, 30)).alias("name"),
    ).withColumn("country", F.substring("station", 1, 2))


# --------------------------------------------------------------------------- stages
def stage_etl(spark, a, rec):
    if a.etl_years:
        y0, y1 = map(int, a.etl_years.split("-"))
        files = [f"{a.raw}/by_year/{y}.csv.gz" for y in range(y0, y1 + 1)]
        files = [f for f in files if os.path.exists(f)]
    else:
        files = [os.path.join(f"{a.raw}/by_year", f) for f in sorted(os.listdir(f"{a.raw}/by_year"))]
    raw = spark.read.csv(files, schema=RAW_SCHEMA)
    o_raw, o_clean = Observation("raw"), Observation("clean")
    raw = raw.filter(F.col("id") != "ID").observe(o_raw, F.count(F.lit(1)).alias("raw_rows"))
    clean = (
        raw.filter(
            F.col("qflag").isNull()
            & F.col("element").isin("TMAX", "TMIN", "PRCP")
            & (F.col("value") != -9999)
        )
        .select(
            F.col("id").alias("station"),
            F.to_date("date", "yyyyMMdd").alias("date"),
            "element",
            (F.col("value") / 10.0).cast("float").alias("value"),
        )
        .withColumn("year", F.year("date"))
        .observe(o_clean, F.count(F.lit(1)).alias("clean_rows"))
    )
    clean.write.mode("overwrite").partitionBy("element", "year").parquet(a.etl_out)
    rec.update(o_raw.get)
    rec.update(o_clean.get)
    rec["raw_gz_bytes"] = sum(os.path.getsize(f) for f in files)
    rec["raw_files"] = len(files)
    rec["parquet_bytes"] = du(a.etl_out)


def stage_profile(spark, a, rec):
    d = spark.read.parquet(a.lake)
    per_el = d.groupBy("element").agg(
        F.count("*").alias("rows"),
        F.approx_count_distinct("station").alias("stations"),
        F.min("year").alias("first_year"),
        F.max("year").alias("last_year"),
    )
    rec["elements"] = [r.asDict() for r in per_el.collect()]
    per_year = d.groupBy("element", "year").agg(
        F.count("*").alias("rows"), F.approx_count_distinct("station").alias("stations")
    )
    export(per_year.orderBy("element", "year"), a.out, "rows_per_year")
    st = stations(spark, a)
    rec["stations_total"] = st.count()
    rec["stations_vn"] = st.filter(F.col("country") == "VM").count()


def stage_format(spark, a, rec):
    years = [y for y in range(2000, 2026) if os.path.exists(f"{a.raw}/by_year/{y}.csv.gz")]
    files = [f"{a.raw}/by_year/{y}.csv.gz" for y in years]

    t0 = time.perf_counter()
    csv = (
        spark.read.csv(files, schema=RAW_SCHEMA)
        .filter((F.col("element") == "TMAX") & F.col("qflag").isNull() & (F.col("value") != -9999))
        .groupBy(F.substring("date", 1, 4).alias("year"))
        .agg(F.avg(F.col("value") / 10.0).alias("tmax"))
        .collect()
    )
    rec["csv_gz_seconds"] = round(time.perf_counter() - t0, 2)

    t0 = time.perf_counter()
    pq = (
        lake(spark, a, ["TMAX"], 2000, 2025)
        .groupBy("year")
        .agg(F.avg("value").alias("tmax"))
        .collect()
    )
    rec["parquet_seconds"] = round(time.perf_counter() - t0, 2)
    rec["csv_bytes_scanned"] = sum(os.path.getsize(f) for f in files)
    rec["parquet_bytes_scanned"] = du(os.path.join(a.lake, "element=TMAX"))
    rec["years"] = len(csv), len(pq)


def stage_normals(spark, a, rec):
    d = lake(spark, a, ["TMAX", "TMIN", "PRCP"], 1991, 2020).withColumn("month", F.month("date"))
    norm = (
        d.groupBy("station", "element", "month")
        .agg(
            F.avg("value").alias("norm"),
            F.percentile_approx("value", 0.9, 1000).alias("p90"),
            F.count("*").alias("n"),
        )
        .filter(F.col("n") >= a.min_normal_days)  # default ~20 years x 22 days of a month
    )
    norm.write.mode("overwrite").parquet(f"{a.out}/normals")
    n = spark.read.parquet(f"{a.out}/normals")
    rec["rows"] = n.count()
    rec["stations"] = n.select("station").distinct().count()


def stage_anomaly(spark, a, rec):
    norm = spark.read.parquet(f"{a.out}/normals").filter(F.col("element") != "PRCP").select(
        "station", "element", "month", "norm"
    )
    d = lake(spark, a, ["TMAX", "TMIN"], 1951, 2025).withColumn("month", F.month("date"))
    sy = (
        d.join(F.broadcast(norm), ["station", "element", "month"])
        .withColumn("anom", F.col("value") - F.col("norm"))
        .groupBy("station", "element", "year")
        .agg(F.avg("anom").alias("anom"), F.count("*").alias("ndays"))
        .filter(F.col("ndays") >= 300)
    )
    sy.write.mode("overwrite").parquet(f"{a.out}/station_year")

    sy = spark.read.parquet(f"{a.out}/station_year")
    st = stations(spark, a)
    g = (
        sy.join(F.broadcast(st.select("station", "lat", "lon", "country")), "station")
        .withColumn("clat", F.floor(F.col("lat") / 5) * 5 + 2.5)
        .withColumn("clon", F.floor(F.col("lon") / 5) * 5 + 2.5)
    )
    cell = g.groupBy("element", "year", "clat", "clon").agg(F.avg("anom").alias("anom"))
    w = F.cos(F.radians("clat"))
    glob = cell.groupBy("element", "year").agg(
        (F.sum(F.col("anom") * w) / F.sum(w)).alias("anom"), F.count("*").alias("cells")
    )
    nst = sy.groupBy("element", "year").agg(F.count("*").alias("stations"))
    rec["global_rows"] = export(glob.join(nst, ["element", "year"]).orderBy("element", "year"), a.out, "global_anomaly")
    vn = g.filter(F.col("country") == "VM").groupBy("element", "year").agg(
        F.avg("anom").alias("anom"), F.count("*").alias("stations")
    )
    rec["vn_rows"] = export(vn.orderBy("element", "year"), a.out, "vn_anomaly")
    rec["station_years"] = sy.count()


def stage_trend(spark, a, rec):
    import numpy as np
    import pandas as pd

    sy = spark.read.parquet(f"{a.out}/station_year").filter(F.col("year").between(1975, 2025))
    schema = "station string, element string, slope_decade double, nyears int, r double"

    def ols(pdf: pd.DataFrame) -> pd.DataFrame:
        if len(pdf) < 40:
            return pd.DataFrame(columns=["station", "element", "slope_decade", "nyears", "r"])
        x = pdf["year"].to_numpy(dtype=float)
        y = pdf["anom"].to_numpy(dtype=float)
        slope, _ = np.polyfit(x, y, 1)
        r = float(np.corrcoef(x, y)[0, 1])
        return pd.DataFrame(
            {
                "station": [pdf["station"].iloc[0]],
                "element": [pdf["element"].iloc[0]],
                "slope_decade": [slope * 10],
                "nyears": [len(pdf)],
                "r": [r],
            }
        )

    tr = sy.groupBy("station", "element").applyInPandas(ols, schema)
    tr = tr.join(F.broadcast(stations(spark, a).select("station", "lat", "lon", "country", "name")), "station")
    tr.write.mode("overwrite").parquet(f"{a.out}/trend")
    tr = spark.read.parquet(f"{a.out}/trend")
    rec["stations"] = export(tr, a.out, "station_trend")
    summ = tr.groupBy("element").agg(
        F.count("*").alias("n"),
        F.percentile_approx("slope_decade", 0.5).alias("median_slope"),
        F.avg((F.col("slope_decade") > 0).cast("int")).alias("share_warming"),
    )
    rec["summary"] = [r.asDict() for r in summ.collect()]


def stage_heatwave(spark, a, rec):
    p90 = (
        spark.read.parquet(f"{a.out}/normals")
        .filter(F.col("element") == "TMAX")
        .select("station", "month", "p90")
    )
    d = lake(spark, a, ["TMAX"], 1951, 2025).withColumn("month", F.month("date"))
    hot = (
        d.join(F.broadcast(p90), ["station", "month"])
        .filter(F.col("value") > F.col("p90"))
        .select("station", "date")
    )
    w = Window.partitionBy("station").orderBy("date")
    runs = (
        hot.withColumn("grp", F.date_sub("date", F.row_number().over(w)))
        .groupBy("station", "grp")
        .agg(F.count("*").alias("len"), F.min("date").alias("start"))
    )
    ev = runs.filter(F.col("len") >= 3).withColumn("year", F.year("start"))
    hw = ev.groupBy("station", "year").agg(F.count("*").alias("events"), F.sum("len").alias("hw_days"))
    base = (
        spark.read.parquet(f"{a.out}/station_year")
        .filter(F.col("element") == "TMAX")
        .select("station", "year")
    )
    full = base.join(hw, ["station", "year"], "left").fillna(0, ["events", "hw_days"])
    full.write.mode("overwrite").parquet(f"{a.out}/heatwave")

    full = spark.read.parquet(f"{a.out}/heatwave").withColumn("country", F.substring("station", 1, 2))
    agg = [F.avg("hw_days").alias("hw_days"), F.avg("events").alias("events"), F.count("*").alias("stations")]
    rec["global_rows"] = export(full.groupBy("year").agg(*agg).orderBy("year"), a.out, "heatwave_global")
    rec["vn_rows"] = export(
        full.filter(F.col("country") == "VM").groupBy("year").agg(*agg).orderBy("year"), a.out, "heatwave_vn"
    )
    tot = full.agg(F.sum("events").alias("events"), F.sum("hw_days").alias("days")).first()
    rec["events_total"], rec["hw_days_total"] = int(tot["events"]), int(tot["days"])


def train_one(pdf):
    import time as _t

    import numpy as np
    import pandas as pd
    from sklearn.ensemble import HistGradientBoostingRegressor

    cols = ["station", "n_train", "n_test", "mae_model", "mae_persistence", "mae_climatology", "fit_seconds"]
    st = pdf["station"].iloc[0]
    wide = pdf.pivot_table(index="date", columns="element", values="value", aggfunc="first")
    wide.index = pd.to_datetime(wide.index)
    wide = wide.sort_index().asfreq("D")
    s = wide["TMAX"]
    df = pd.DataFrame({"y": s})
    for k in range(1, 8):
        df[f"lag{k}"] = s.shift(k)
    for el in ("TMIN", "PRCP"):
        if el in wide:
            df[f"{el.lower()}_lag1"] = wide[el].shift(1)
            df[f"{el.lower()}_lag2"] = wide[el].shift(2)
    df["roll7"] = s.shift(1).rolling(7, min_periods=4).mean()
    df["roll30"] = s.shift(1).rolling(30, min_periods=15).mean()
    doy = df.index.dayofyear.to_numpy()
    df["sin"] = np.sin(2 * np.pi * doy / 365.25)
    df["cos"] = np.cos(2 * np.pi * doy / 365.25)
    df = df.dropna(subset=["y", "lag1"])
    tr, te = df[df.index.year <= 2021], df[df.index.year >= 2022]
    if len(tr) < 2000 or len(te) < 200:
        return pd.DataFrame(columns=cols)
    feats = [c for c in df.columns if c != "y"]
    t0 = _t.perf_counter()
    m = HistGradientBoostingRegressor(max_iter=300, learning_rate=0.05, max_leaf_nodes=31, random_state=0)
    m.fit(tr[feats], tr["y"])
    fit_s = _t.perf_counter() - t0
    pred = m.predict(te[feats])
    clim = tr.groupby(tr.index.dayofyear)["y"].mean()
    clim_pred = pd.Series(te.index.dayofyear).map(clim).to_numpy()
    y = te["y"].to_numpy()
    return pd.DataFrame(
        [
            [
                st,
                len(tr),
                len(te),
                float(np.mean(np.abs(pred - y))),
                float(np.mean(np.abs(te["lag1"].to_numpy() - y))),
                float(np.nanmean(np.abs(clim_pred - y))),
                fit_s,
            ]
        ],
        columns=cols,
    )


def stage_models(spark, a, rec):
    d = lake(spark, a, ["TMAX", "TMIN", "PRCP"], 2000, 2025).select("station", "date", "element", "value")
    cov = (
        d.filter(F.col("element") == "TMAX").groupBy("station").count().filter(F.col("count") >= a.min_model_days)
    )
    sel = cov.withColumn("h", F.xxhash64("station")).orderBy("h").limit(a.max_stations).select("station")
    sel = sel.cache()
    rec["stations_eligible"] = cov.count()
    rec["stations"] = sel.count()
    schema = (
        "station string, n_train int, n_test int, mae_model double, mae_persistence double, "
        "mae_climatology double, fit_seconds double"
    )
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")
    data = d.join(F.broadcast(sel), "station").repartition(a.model_partitions, "station")
    res = data.groupBy("station").applyInPandas(train_one, schema)
    res.write.mode("overwrite").parquet(f"{a.out}/models")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    res = spark.read.parquet(f"{a.out}/models")
    rec["models"] = export(res, a.out, "models")
    s = res.agg(
        F.avg("mae_model").alias("mae_model"),
        F.avg("mae_persistence").alias("mae_persistence"),
        F.avg("mae_climatology").alias("mae_climatology"),
        F.sum("fit_seconds").alias("fit_seconds_total"),
        F.sum("n_train").alias("train_rows"),
    ).first()
    rec.update({k: round(float(v), 4) for k, v in s.asDict().items()})


def stage_kmeans(spark, a, rec):
    from pyspark.ml import Pipeline
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.evaluation import ClusteringEvaluator
    from pyspark.ml.feature import StandardScaler, VectorAssembler

    n = spark.read.parquet(f"{a.out}/normals")
    n = n.withColumn(
        "v", F.when(F.col("element") == "PRCP", F.log1p(F.col("norm") * 30.4)).otherwise(F.col("norm"))
    ).withColumn("k", F.concat("element", F.lit("_"), F.lpad(F.col("month").cast("string"), 2, "0")))
    keys = [f"{e}_{m:02d}" for e in ("TMAX", "TMIN", "PRCP") for m in range(1, 13)]
    wide = n.groupBy("station").pivot("k", keys).agg(F.first("v")).dropna()
    model = Pipeline(
        stages=[
            VectorAssembler(inputCols=keys, outputCol="raw"),
            StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
            KMeans(k=a.k, seed=42, maxIter=50, featuresCol="features", predictionCol="cluster"),
        ]
    ).fit(wide)
    pred = model.transform(wide).cache()
    rec["stations"] = pred.count()
    rec["silhouette"] = round(ClusteringEvaluator(featuresCol="features", predictionCol="cluster").evaluate(pred), 4)
    tmax = [F.col(f"TMAX_{m:02d}") for m in range(1, 13)]
    tmin = [F.col(f"TMIN_{m:02d}") for m in range(1, 13)]
    prcp = [F.expm1(F.col(f"PRCP_{m:02d}")) for m in range(1, 13)]
    out = pred.select(
        "station",
        "cluster",
        (sum(tmax) / 12).alias("tmax_mean"),
        (sum(tmin) / 12).alias("tmin_mean"),
        sum(prcp).alias("prcp_annual"),
        (F.greatest(*tmax) - F.least(*tmin)).alias("range"),
    ).join(F.broadcast(stations(spark, a).select("station", "lat", "lon", "country")), "station")
    export(out, a.out, "kmeans_stations")
    centers = out.groupBy("cluster").agg(
        F.count("*").alias("stations"),
        F.avg("tmax_mean").alias("tmax_mean"),
        F.avg("tmin_mean").alias("tmin_mean"),
        F.avg("prcp_annual").alias("prcp_annual"),
        F.avg("range").alias("range"),
        F.avg("lat").alias("lat_mean"),
    )
    export(centers.orderBy("cluster"), a.out, "kmeans_centers")


STAGES = {
    "etl": stage_etl,
    "profile": stage_profile,
    "format": stage_format,
    "normals": stage_normals,
    "anomaly": stage_anomaly,
    "trend": stage_trend,
    "heatwave": stage_heatwave,
    "models": stage_models,
    "kmeans": stage_kmeans,
}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--stages", default=",".join(ALL_STAGES))
    p.add_argument("--raw", default="/data/raw")
    p.add_argument("--lake", default="/data/lake/daily")
    p.add_argument("--etl-out", default=None, help="defaults to --lake")
    p.add_argument("--out", default=None, help="defaults to /data/runs/<run-id>")
    p.add_argument("--max-stations", type=int, default=2000)
    p.add_argument("--model-partitions", type=int, default=64)
    p.add_argument("--k", type=int, default=6)
    p.add_argument("--min-normal-days", type=int, default=450)
    p.add_argument("--etl-years", default=None, help="e.g. 2001-2025; default all files")
    p.add_argument("--min-model-days", type=int, default=8000)
    p.add_argument("--cleanup-etl", action="store_true", help="delete --etl-out after the run")
    a = p.parse_args()
    a.etl_out = a.etl_out or a.lake
    a.out = a.out or f"/data/runs/{a.run_id}"

    spark = SparkSession.builder.appName(f"ghcn-{a.run_id}").getOrCreate()
    bench = Bench(spark, a)
    t0 = time.perf_counter()
    for name in a.stages.split(","):
        with bench.stage(name) as rec:
            STAGES[name](spark, a, rec)
    bench.doc["total_seconds"] = round(time.perf_counter() - t0, 2)
    bench.doc["finished_utc"] = datetime.now(timezone.utc).isoformat()
    bench.flush()
    if a.cleanup_etl and a.etl_out != a.lake:
        shutil.rmtree(a.etl_out, ignore_errors=True)
    print(json.dumps(bench.doc, indent=2, default=str), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
