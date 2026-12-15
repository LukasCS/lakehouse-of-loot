"""Re-measure every number in the README: invent the full-size logs, run the lakehouse, save the results.

    python tools/prove.py                 # about 4 minutes on 4 cores; writes tools/prove-result.json and site/report.json

Same seed, same logs: the event counts repeat exactly. The timings change with the machine.
"""
from __future__ import annotations

import csv
import json
import platform
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from lakehouse.generate import generate  # noqa: E402
from lakehouse import pipeline as P  # noqa: E402


def main() -> int:
    work = ROOT / "work"
    shutil.rmtree(work, ignore_errors=True)
    t0 = time.perf_counter()
    gen = generate(players=1000, days=5, bot_share=0.10, seed=7, out=work / "landing")
    gen_s = round(time.perf_counter() - t0, 1)
    run = P.run_all(work / "landing", work / "lake", work / "labels.csv", "2026-11-05", "9999-12-31")
    run["generated"] = gen
    run["timings_s"]["generate"] = gen_s
    run["mules"] = [r["player_id"] for r in csv.DictReader((work / "mules.csv").open())]
    run["machine"] = {"python": platform.python_version(), "cores": __import__("os").cpu_count(),
                      "system": platform.system()}
    (work / "run.json").write_text(json.dumps(run, indent=1, default=str))
    (ROOT / "site" / "report.json").write_text(json.dumps(run, indent=1, default=str))

    m, h, r = run["model"], run["model"]["without_fakeable"], run["model"]["rule"]
    b1, b2, b3 = run["batches"]
    mule_hits = sum(x["to_player"] in run["mules"] for x in run["report"]["receivers"][: len(run["mules"])])
    out = {
        "events_invented": gen["events"], "lines_written": gen["lines"], "files": gen["files"],
        "duplicates_sent": gen["duplicates"], "late_events": gen["late"], "broken_lines": gen["broken"],
        "bronze_lines": run["bronze_rows"], "silver_events": run["silver_rows"],
        "rejects": b1["rejects"] + b2["rejects"],
        "batch_1_files": b1["new_files"], "batch_2_files": b2["new_files"], "rerun_files": b3["new_files"],
        "merge_skipped_in_batch_2": b2["merge_already_there"],
        "silver_versions": run["time_travel"],
        "files_before_after_optimize": [run["optimize"]["files_before"], run["optimize"]["files_after"]],
        "test_players": m["test_players"], "test_bots": m["test_bots"],
        "all_features": {"auc_roc": round(m["auc_roc"], 3), "precision": round(m["model"]["precision"], 3),
                         "recall": round(m["model"]["recall"], 3), "tp_fp_fn": [m["model"]["tp"], m["model"]["fp"], m["model"]["fn"]]},
        "without_fakeable": {"auc_roc": round(h["auc_roc"], 3), "precision": round(h["precision"], 3),
                             "recall": round(h["recall"], 3), "tp_fp_fn": [h["tp"], h["fp"], h["fn"]]},
        "hand_rule": {"precision": round(r["precision"], 3), "recall": round(r["recall"], 3), "tp_fp_fn": [r["tp"], r["fp"], r["fn"]]},
        "top_receivers_that_are_mules": f"{mule_hits} of {len(run['mules'])}",
        "seconds": run["timings_s"],
        "spark": run["spark"], "spark_master": run["spark_master"], "spark_cores": run["spark_cores"],
        "machine": run["machine"],
    }
    (ROOT / "tools" / "prove-result.json").write_text(json.dumps(out, indent=1))
    for k, v in out.items():
        print(f"{k}: {v}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
