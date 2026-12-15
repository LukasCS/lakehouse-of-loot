"""Run the whole lakehouse on a small invented game and check each layer against the raw files.

    python tools/see_it_run.py            # about a minute; exit 0 means every check passed

The checks recount everything in plain Python from the landing files, so the Spark answers are compared with
an independent count, not with themselves.
"""
from __future__ import annotations

import csv
import glob
import json
import shutil
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from lakehouse.generate import generate  # noqa: E402
from lakehouse import pipeline as P  # noqa: E402

results: list[tuple[bool, str]] = []


def check(ok: bool, text: str) -> None:
    results.append((bool(ok), text))
    print(f"{'PASS' if ok else 'FAIL'}  {text}", flush=True)


def recount(landing: Path) -> dict:
    """Count lines, readable events and unique event ids straight from the files."""
    lines = readable = 0
    ids: set[str] = set()
    for f in sorted(glob.glob(str(landing / "date=*" / "*.jsonl"))):
        for line in Path(f).read_text().splitlines():
            if not line.strip():
                continue
            lines += 1
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            if isinstance(ev, dict) and ev.get("event_id") and ev.get("player_id"):
                readable += 1
                ids.add(ev["event_id"])
    return {"lines": lines, "readable": readable, "unique_ids": len(ids)}


def main() -> int:
    keep = "--keep" in sys.argv
    work = Path(tempfile.mkdtemp(prefix="lakehouse-check-"))
    t0 = time.perf_counter()
    try:
        gen = generate(players=300, days=3, bot_share=0.10, seed=11, out=work / "landing")
        print(f"invented {gen['events']:,} events from {gen['players']} players ({gen['bots']} bots), "
              f"{gen['lines']:,} lines in {gen['files']} files", flush=True)
        raw = recount(work / "landing")
        check(raw["lines"] == gen["lines"], f"landing files hold the {gen['lines']:,} lines the generator wrote")

        run = P.run_all(work / "landing", work / "lake", work / "labels.csv", "2026-11-03", "9999-12-31")
        b1, b2, b3 = run["batches"]
        check(run["bronze_rows"] == raw["lines"], f"bronze keeps every line: {run['bronze_rows']:,} of {raw['lines']:,}")
        check(b1["new_files"] > 0 and b2["new_files"] > 0,
              f"two ingest batches read new files: {b1['new_files']} then {b2['new_files']}")
        check(b3["new_files"] == 0 and b3["lines"] == 0, "running the ingest again reads 0 files and adds 0 lines")
        check(run["silver_rows"] == raw["unique_ids"],
              f"silver holds one row per unique readable event: {run['silver_rows']:,} (Python count {raw['unique_ids']:,})")
        rejects = b1["rejects"] + b2["rejects"]
        check(rejects == raw["lines"] - raw["readable"] == gen["broken"],
              f"every broken line went to rejects: {rejects} (generator broke {gen['broken']})")
        check(b2["merge_already_there"] > 0,
              f"MERGE skipped {b2['merge_already_there']} duplicates whose first copy came in batch 1")

        spark = P.spark_session("see-it-run")
        from pyspark.sql import functions as F
        ev = spark.read.format("delta").load(str(work / "lake/silver/events"))
        dup = ev.groupBy("event_id").count().where("count > 1").count()
        check(dup == 0, "no event_id appears twice in silver")
        no_time = ev.where(F.col("event_ts").isNull()).count()
        gens = sorted(r[0] for r in ev.select("client_generation").distinct().collect())
        check(no_time == 0 and gens == [1, 2],
              "old client times (epoch ms) and new client times (ISO text) both became one timestamp column")
        tt = run["time_travel"]
        check(tt[1] == b1["merge_inserted"] and max(tt.values()) == run["silver_rows"],
              f"time travel: silver version 1 has {tt[1]:,} rows (batch 1), latest has {run['silver_rows']:,}")
        players = ev.select("player_id").distinct().count()
        check(run["gold"]["player_features"] == players,
              f"gold has one feature row for each of the {players} players seen in silver")

        m = run["model"]
        check(m["auc_roc"] >= 0.9, f"model with all features: AUC {m['auc_roc']:.3f} on {m['test_players']} held-out players")
        h = m["without_fakeable"]
        check(h["auc_roc"] >= 0.8, f"model without the easy-to-fake features: AUC {h['auc_roc']:.3f}, "
              f"precision {h['precision']:.2f}, recall {h['recall']:.2f}")
        mules = {r["player_id"] for r in csv.DictReader((work / "mules.csv").open())}
        top = [r["to_player"] for r in run["report"]["receivers"][: len(mules)]]
        check(set(top) <= mules and len(top) == len(mules),
              f"the {len(mules)} accounts that received the most gold from flagged players are the planted mules")
        spark.stop()
    finally:
        if keep:
            print(f"kept {work}")
        else:
            shutil.rmtree(work, ignore_errors=True)
    passed = sum(ok for ok, _ in results)
    print(f"\n{passed} of {len(results)} checks passed in {time.perf_counter() - t0:.0f} s")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
