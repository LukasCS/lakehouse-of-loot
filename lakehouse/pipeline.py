"""Bronze, silver and gold Delta tables from the raw game logs, then a model that finds bots.

    python -m lakehouse.pipeline run-all          # two ingest batches, a rerun, gold, model, report

Layers, all Delta tables under work/lake/:
  bronze/events_raw    every line as it arrived, with its file and batch. Append only; a file is read once.
  silver/events        one typed row per event: parsed, time unified, duplicates gone. MERGE on event_id.
  silver/rejects       lines that could not be read, with the reason.
  gold/player_daily    one row per player and day.
  gold/player_features one row per player: the behaviour the model looks at.
  gold/economy_daily   gold entering the world per zone and day.
  gold/bot_scores      the model's probability that a player is a bot.
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import re
import time
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("type", T.StringType()),
    T.StructField("player_id", T.StringType()),
    T.StructField("server", T.StringType()),
    T.StructField("ts", T.StringType()),  # ISO text, or epoch milliseconds from the old client
    T.StructField("zone", T.StringType()),
    T.StructField("mob", T.StringType()),
    T.StructField("item", T.StringType()),
    T.StructField("rarity", T.StringType()),
    T.StructField("gold", T.LongType()),
    T.StructField("to_player", T.StringType()),
    T.StructField("text", T.StringType()),
    T.StructField("client_version", T.StringType()),
])
EVENT_TYPES = ["login", "logout", "kill", "loot", "move", "chat", "quest_complete", "trade", "death", "vendor_buy"]
FEATURES = ["events_per_active_hour", "kill_gap_cv", "mean_kill_gap_s", "zones_visited", "chat_share", "quest_share",
            "hours_of_day_active", "longest_session_h", "gold_out_share", "trade_partners", "deaths_per_100_kills",
            "active_days"]
# Features a smarter bot could fake cheaply (say a line, do a quest, trade with several accounts, die now and then).
# The second model is trained without them, to see what is left in the timing and movement alone.
FAKEABLE = ["chat_share", "quest_share", "trade_partners", "deaths_per_100_kills", "gold_out_share", "zones_visited"]


def spark_session(app: str = "lakehouse-of-loot") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "8"))
        .config("spark.driver.memory", os.environ.get("DRIVER_MEMORY", "4g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def table_path(lake: Path, name: str) -> str:
    return str(lake / name)


def exists(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


# ---------------------------------------------------------------- bronze
def ingest_bronze(spark: SparkSession, landing: Path, lake: Path, until: str, batch_id: int) -> dict:
    """Append every landing file not seen before (dated up to `until`) as raw lines."""
    path = table_path(lake, "bronze/events_raw")
    files = sorted(glob.glob(str(landing / "date=*" / "*.jsonl")))
    files = [f for f in files if re.search(r"date=(\d{4}-\d{2}-\d{2})", f).group(1) <= until]
    rel = {os.path.relpath(f, landing): f for f in files}
    seen: set[str] = set()
    if exists(spark, path):
        seen = {r.source_file for r in spark.read.format("delta").load(path).select("source_file").distinct().collect()}
    new = [rel[k] for k in sorted(rel) if k not in seen]
    if not new:
        return {"batch": batch_id, "new_files": 0, "lines": 0}
    landing_uri = Path(landing).resolve().as_uri().replace("file://", "")
    df = (
        spark.read.text(new)
        .withColumn("_file", F.input_file_name())
        .withColumn("source_file", F.regexp_replace(F.regexp_replace("_file", "^file:", ""), "^.*?" + re.escape(landing_uri) + "/?", ""))
        .withColumn("source_date", F.regexp_extract("source_file", r"date=(\d{4}-\d{2}-\d{2})", 1))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("ingested_at", F.current_timestamp())
        .drop("_file")
        .where(F.length(F.trim("value")) > 0)
    )
    df.write.format("delta").mode("append").partitionBy("source_date").save(path)
    lines = spark.read.format("delta").load(path).where(F.col("batch_id") == batch_id).count()
    return {"batch": batch_id, "new_files": len(new), "lines": lines}


# ---------------------------------------------------------------- silver
def parse_events(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split raw lines into typed events and rejects (with a reason)."""
    p = raw.withColumn("e", F.from_json("value", EVENT_SCHEMA, {"mode": "PERMISSIVE"}))
    ts_text = F.col("e.ts")
    ts = (F.when(ts_text.rlike(r"^\d{12,14}$"), F.timestamp_millis(ts_text.cast("long")))
          .otherwise(F.to_timestamp(ts_text, "yyyy-MM-dd'T'HH:mm:ss.SSSX")))
    p = p.withColumn("event_ts", ts)
    reason = (
        F.when(F.col("e").isNull() | F.col("e.event_id").isNull(), F.lit("not readable as an event"))
        .when(F.col("e.player_id").isNull(), F.lit("no player"))
        .when(~F.col("e.type").isin(EVENT_TYPES), F.lit("unknown event type"))
        .when(F.col("event_ts").isNull(), F.lit("no usable time"))
    )
    p = p.withColumn("reject_reason", reason)
    rejects = p.where(F.col("reject_reason").isNotNull()).select(
        "value", "reject_reason", "source_file", "batch_id", "ingested_at")
    good = p.where(F.col("reject_reason").isNull()).select(
        F.col("e.event_id").alias("event_id"), F.col("e.type").alias("type"), F.col("e.player_id").alias("player_id"),
        F.col("e.server").alias("server"), "event_ts", F.to_date("event_ts").alias("event_date"),
        F.col("e.zone").alias("zone"), F.col("e.mob").alias("mob"), F.col("e.item").alias("item"),
        F.col("e.rarity").alias("rarity"), F.col("e.gold").alias("gold"), F.col("e.to_player").alias("to_player"),
        F.col("e.text").alias("chat_text"), F.col("e.client_version").alias("client_version"),
        F.when(F.col("e.ts").rlike(r"^\d+$"), F.lit(1)).otherwise(F.lit(2)).alias("client_generation"),
        "source_file", "batch_id",
    )
    return good, rejects


def build_silver(spark: SparkSession, lake: Path, batch_id: int) -> dict:
    bronze = spark.read.format("delta").load(table_path(lake, "bronze/events_raw")).where(F.col("batch_id") == batch_id)
    good, rejects = parse_events(bronze)
    in_batch = good.count()
    good = good.dropDuplicates(["event_id"])
    unique_in_batch = good.count()
    rej_n = rejects.count()
    rejects.write.format("delta").mode("append").save(table_path(lake, "silver/rejects"))

    path = table_path(lake, "silver/events")
    if not exists(spark, path):
        good.limit(0).write.format("delta").partitionBy("event_date").save(path)
    target = DeltaTable.forPath(spark, path)
    (target.alias("t")
     .merge(good.alias("s"), "t.event_id = s.event_id AND t.event_date = s.event_date")
     .whenNotMatchedInsertAll()
     .execute())
    last = target.history(1).collect()[0]
    m = last["operationMetrics"]
    return {"batch": batch_id, "readable_events": in_batch, "duplicates_in_batch": in_batch - unique_in_batch,
            "rejects": rej_n, "merge_inserted": int(m.get("numTargetRowsInserted", 0)),
            "merge_already_there": unique_in_batch - int(m.get("numTargetRowsInserted", 0)),
            "silver_version": int(last["version"])}


def optimize_silver(spark: SparkSession, lake: Path) -> dict:
    t = DeltaTable.forPath(spark, table_path(lake, "silver/events"))
    before = t.detail().select("numFiles").collect()[0][0]
    t.optimize().executeZOrderBy("player_id")
    after = t.detail().select("numFiles").collect()[0][0]
    return {"files_before": before, "files_after": after}


# ---------------------------------------------------------------- gold
def build_gold(spark: SparkSession, lake: Path) -> dict:
    ev = spark.read.format("delta").load(table_path(lake, "silver/events"))
    is_ = lambda t: F.when(F.col("type") == t, 1).otherwise(0)  # noqa: E731

    daily = ev.groupBy("player_id", "event_date").agg(
        F.count("*").alias("events"),
        F.sum(is_("kill")).alias("kills"),
        F.sum(is_("loot")).alias("loot_drops"),
        F.sum(F.when(F.col("type") == "loot", F.col("gold")).otherwise(0)).alias("gold_looted"),
        F.sum(F.when(F.col("type") == "quest_complete", F.col("gold")).otherwise(0)).alias("gold_from_quests"),
        F.sum(F.when(F.col("type") == "trade", F.col("gold")).otherwise(0)).alias("gold_traded_out"),
        F.sum(is_("chat")).alias("chats"),
        F.sum(is_("quest_complete")).alias("quests"),
        F.sum(is_("death")).alias("deaths"),
        F.countDistinct(F.date_trunc("hour", "event_ts")).alias("active_hours"),
    )
    daily.write.format("delta").mode("overwrite").save(table_path(lake, "gold/player_daily"))

    # Gaps between one player's kills: bots kill at a steady pace, people do not.
    w = Window.partitionBy("player_id").orderBy("event_ts")
    kills = (ev.where(F.col("type") == "kill")
             .withColumn("gap", F.col("event_ts").cast("double") - F.lag(F.col("event_ts").cast("double")).over(w))
             .where((F.col("gap") > 0) & (F.col("gap") < 300)))
    gaps = kills.groupBy("player_id").agg(F.avg("gap").alias("mean_kill_gap_s"), F.stddev("gap").alias("sd_gap"))
    gaps = gaps.withColumn("kill_gap_cv", F.col("sd_gap") / F.col("mean_kill_gap_s")).drop("sd_gap")

    # Sessions: a new one starts after 30 minutes without an event.
    s = (ev.select("player_id", "event_ts")
         .withColumn("t", F.col("event_ts").cast("double"))
         .withColumn("prev", F.lag("t").over(w))
         .withColumn("new", F.when(F.col("prev").isNull() | (F.col("t") - F.col("prev") > 1800), 1).otherwise(0))
         .withColumn("session", F.sum("new").over(w.rowsBetween(Window.unboundedPreceding, 0))))
    sessions = (s.groupBy("player_id", "session").agg(((F.max("t") - F.min("t")) / 3600).alias("hours"))
                .groupBy("player_id").agg(F.max("hours").alias("longest_session_h")))

    per = ev.groupBy("player_id").agg(
        F.count("*").alias("events"),
        F.sum(is_("kill")).alias("kills"),
        F.sum(is_("chat")).alias("chats"),
        F.sum(is_("quest_complete")).alias("quests"),
        F.sum(is_("death")).alias("deaths"),
        F.countDistinct("zone").alias("zones_visited"),
        F.countDistinct(F.hour("event_ts")).alias("hours_of_day_active"),
        F.countDistinct(F.date_trunc("hour", "event_ts")).alias("active_hours"),
        F.countDistinct("event_date").alias("active_days"),
        F.sum(F.when(F.col("type") == "loot", F.col("gold")).otherwise(0)).alias("gold_looted"),
        F.sum(F.when(F.col("type") == "trade", F.col("gold")).otherwise(0)).alias("gold_traded_out"),
        F.countDistinct(F.when(F.col("type") == "trade", F.col("to_player"))).alias("trade_partners"),
    )
    feats = (per.join(gaps, "player_id", "left").join(sessions, "player_id", "left")
             .withColumn("events_per_active_hour", F.col("events") / F.col("active_hours"))
             .withColumn("chat_share", F.col("chats") / F.col("events"))
             .withColumn("quest_share", F.col("quests") / F.col("events"))
             .withColumn("gold_out_share", F.when(F.col("gold_looted") > 0, F.col("gold_traded_out") / F.col("gold_looted")).otherwise(0.0))
             .withColumn("deaths_per_100_kills", F.when(F.col("kills") > 0, 100 * F.col("deaths") / F.col("kills")).otherwise(0.0))
             .fillna({"kill_gap_cv": 0.0, "mean_kill_gap_s": 0.0, "longest_session_h": 0.0}))
    feats.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(table_path(lake, "gold/player_features"))

    econ = (ev.where(F.col("gold").isNotNull() & F.col("zone").isNotNull())
            .groupBy("event_date", "zone").agg(
                F.sum(F.when(F.col("type") == "loot", F.col("gold")).otherwise(0)).alias("gold_looted"),
                F.sum(F.when(F.col("type") == "quest_complete", F.col("gold")).otherwise(0)).alias("gold_from_quests"),
                F.sum(F.when(F.col("type") == "vendor_buy", -F.col("gold")).otherwise(0)).alias("gold_spent_at_vendors")))
    econ.write.format("delta").mode("overwrite").save(table_path(lake, "gold/economy_daily"))
    return {"player_daily": daily.count(), "player_features": feats.count(), "economy_daily": econ.count()}


# ---------------------------------------------------------------- model
def train_model(spark: SparkSession, lake: Path, labels_csv: Path, seed: int = 42) -> dict:
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import RandomForestClassifier
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.ml.feature import VectorAssembler

    feats = spark.read.format("delta").load(table_path(lake, "gold/player_features"))
    labels = spark.read.option("header", True).csv(str(labels_csv)).select("player_id", F.col("is_bot").cast("double").alias("label"))
    data = feats.join(labels, "player_id")
    # Split by player, the same way every run: 70 % to learn, 30 % to test.
    data = data.withColumn("bucket", F.abs(F.hash("player_id")) % 100)
    train, test = data.where(F.col("bucket") < 70), data.where(F.col("bucket") >= 70)
    # The forest draws its bootstrap samples per partition, so the same seed gave a different model when the
    # training rows were spread over a different number of partitions (4 cores vs 16 cores). One sorted
    # partition makes the model the same on every machine; the training set is only a few hundred rows.
    train = train.orderBy("player_id").coalesce(1)

    def fit(cols):
        return Pipeline(stages=[
            VectorAssembler(inputCols=cols, outputCol="features"),
            RandomForestClassifier(labelCol="label", featuresCol="features", numTrees=100, maxDepth=6, seed=seed),
        ]).fit(train)

    p1 = F.udf(lambda v: float(v[1]), T.DoubleType())
    roc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    pr = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
    model = fit(FEATURES)
    pred = model.transform(test).withColumn("p_bot", p1("probability"))
    auc, pr_auc = roc.evaluate(pred), pr.evaluate(pred)
    hard_cols = [c for c in FEATURES if c not in FAKEABLE]
    hard_pred = fit(hard_cols).transform(test).withColumn("p_bot", p1("probability"))

    def confusion(df, flag):
        c = {(int(r["label"]), int(r["f"])): r["n"] for r in df.withColumn("f", flag).groupBy("label", "f").agg(F.count("*").alias("n")).collect()}
        tp, fp, fn, tn = c.get((1, 1), 0), c.get((0, 1), 0), c.get((1, 0), 0), c.get((0, 0), 0)
        prec = tp / (tp + fp) if tp + fp else 0.0
        rec = tp / (tp + fn) if tp + fn else 0.0
        return {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": prec, "recall": rec}

    model_cm = confusion(pred, (F.col("p_bot") >= 0.5).cast("int"))
    hard = dict(confusion(hard_pred, (F.col("p_bot") >= 0.5).cast("int")), features=hard_cols,
                auc_roc=roc.evaluate(hard_pred), auc_pr=pr.evaluate(hard_pred))
    # A rule a moderator might write by hand, for comparison: very steady kills in a long session.
    rule_cm = confusion(pred, ((F.col("kill_gap_cv") < 0.3) & (F.col("longest_session_h") > 2)).cast("int"))

    rf = model.stages[-1]
    importance = sorted(zip(FEATURES, [float(x) for x in rf.featureImportances.toArray()]), key=lambda x: -x[1])

    scored = model.transform(feats).withColumn("p_bot", p1("probability")).select(
        "player_id", F.round("p_bot", 4).alias("p_bot"), (F.col("p_bot") >= 0.5).alias("flagged"), *FEATURES)
    scored.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(table_path(lake, "gold/bot_scores"))
    return {"train_players": train.count(), "test_players": test.count(), "test_bots": int(test.where("label = 1").count()),
            "auc_roc": auc, "auc_pr": pr_auc, "model": model_cm, "rule": rule_cm, "without_fakeable": hard, "importance": importance,
            "flagged_total": scored.where("flagged").count()}


# ---------------------------------------------------------------- report
def report(spark: SparkSession, lake: Path) -> dict:
    scores = spark.read.format("delta").load(table_path(lake, "gold/bot_scores"))
    ev = spark.read.format("delta").load(table_path(lake, "silver/events"))
    flagged = scores.where("flagged").select("player_id")
    receivers = (ev.where(F.col("type") == "trade").join(flagged, "player_id")
                 .groupBy("to_player").agg(F.sum("gold").alias("gold_received"), F.countDistinct("player_id").alias("from_flagged"))
                 .orderBy(F.desc("gold_received")).limit(15))
    loot = ev.where(F.col("type") == "loot")
    share = (loot.join(flagged.withColumn("f", F.lit(1)), "player_id", "left")
             .groupBy("event_date").agg(F.sum("gold").alias("all"), F.sum(F.when(F.col("f") == 1, F.col("gold")).otherwise(0)).alias("flagged"))
             .orderBy("event_date"))
    econ = spark.read.format("delta").load(table_path(lake, "gold/economy_daily")).orderBy("event_date", "zone")
    hist = []
    for name in ["bronze/events_raw", "silver/events", "silver/rejects", "gold/player_features", "gold/bot_scores"]:
        for h in DeltaTable.forPath(spark, table_path(lake, name)).history().orderBy("version").collect():
            hist.append({"table": name, "version": h["version"], "operation": h["operation"],
                         "metrics": {k: v for k, v in (h["operationMetrics"] or {}).items()
                                     if k in ("numOutputRows", "numTargetRowsInserted", "numFiles", "numAddedFiles",
                                              "numRemovedFiles", "numSourceRows")}})
    top = scores.orderBy(F.desc("p_bot"), "player_id").limit(12).toPandas().to_dict("records")
    reject_reasons = {r["reject_reason"]: r["n"] for r in spark.read.format("delta").load(table_path(lake, "silver/rejects"))
                      .groupBy("reject_reason").agg(F.count("*").alias("n")).collect()}
    return {
        "receivers": [r.asDict() for r in receivers.collect()],
        "loot_share": [{"date": str(r["event_date"]), "all": r["all"], "flagged": r["flagged"]} for r in share.collect()],
        "economy": [{"date": str(r["event_date"]), "zone": r["zone"], "gold_looted": r["gold_looted"],
                     "gold_from_quests": r["gold_from_quests"], "gold_spent_at_vendors": r["gold_spent_at_vendors"]} for r in econ.collect()],
        "history": hist,
        "top_scores": top,
        "reject_reasons": reject_reasons,
    }


def time_travel(spark: SparkSession, lake: Path) -> dict:
    path = table_path(lake, "silver/events")
    versions = [r["version"] for r in DeltaTable.forPath(spark, path).history().collect()]
    out = {}
    for v in sorted(versions):
        out[int(v)] = spark.read.format("delta").option("versionAsOf", v).load(path).count()
    return out


def run_all(landing: Path, lake: Path, labels: Path, until_first: str, until_last: str) -> dict:
    spark = spark_session()
    run: dict = {"spark": spark.version, "spark_master": spark.sparkContext.master,
                 "spark_cores": spark.sparkContext.defaultParallelism, "batches": [], "timings_s": {}}
    t0 = time.perf_counter()

    def timed(key, fn, *a):
        s = time.perf_counter()
        r = fn(*a)
        run["timings_s"][key] = round(time.perf_counter() - s, 1)
        return r

    for batch_id, until in ((1, until_first), (2, until_last), (3, until_last)):
        b = timed(f"bronze_batch_{batch_id}", ingest_bronze, spark, landing, lake, until, batch_id)
        if b["new_files"]:
            b.update(timed(f"silver_batch_{batch_id}", build_silver, spark, lake, batch_id))
        run["batches"].append(b)
    run["optimize"] = timed("optimize", optimize_silver, spark, lake)
    run["silver_rows"] = spark.read.format("delta").load(table_path(lake, "silver/events")).count()
    run["bronze_rows"] = spark.read.format("delta").load(table_path(lake, "bronze/events_raw")).count()
    run["time_travel"] = timed("time_travel", time_travel, spark, lake)
    run["gold"] = timed("gold", build_gold, spark, lake)
    run["model"] = timed("model", train_model, spark, lake, labels)
    run["report"] = timed("report", report, spark, lake)
    run["timings_s"]["total"] = round(time.perf_counter() - t0, 1)
    spark.stop()
    return run


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["run-all"])
    ap.add_argument("--work", default="work")
    ap.add_argument("--until-first", default="2026-11-05")
    ap.add_argument("--until-last", default="9999-12-31", help="last landing date to read (default: all)")
    ap.add_argument("--out", default=None, help="where to write the run summary (default: WORK/run.json)")
    a = ap.parse_args()
    work = Path(a.work)
    run = run_all(work / "landing", work / "lake", work / "labels.csv", a.until_first, a.until_last)
    gen = work / "generated.json"
    if gen.exists():
        run["generated"] = json.loads(gen.read_text())
    out = Path(a.out) if a.out else work / "run.json"
    out.write_text(json.dumps(run, indent=1, default=str))
    m = run["model"]
    print(f"bronze {run['bronze_rows']:,} lines, silver {run['silver_rows']:,} events; batches: {run['batches']}")
    print(f"model on {m['test_players']} test players ({m['test_bots']} bots): AUC {m['auc_roc']:.3f}, "
          f"precision {m['model']['precision']:.3f}, recall {m['model']['recall']:.3f}; rule precision "
          f"{m['rule']['precision']:.3f}, recall {m['rule']['recall']:.3f}; without fakeable features AUC "
          f"{m['without_fakeable']['auc_roc']:.3f}, precision {m['without_fakeable']['precision']:.3f}, recall {m['without_fakeable']['recall']:.3f}")
    print(f"timings: {run['timings_s']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
