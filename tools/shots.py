"""Draw the README screenshots from a real run: site/report.json and shots/see_it_run.txt.

    python tools/shots.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
from textshot import text_png  # noqa: E402

A, B, C = "#2f6f9f", "#c0563a", "#8a8f98"


def fig():
    f = plt.figure(figsize=(12.8, 8.0), dpi=100)
    return f


def main() -> int:
    d = json.loads((ROOT / "site/report.json").read_text())
    out = ROOT / "shots"
    text_png((out / "see_it_run.txt").read_text(), str(out / "1-see-it-run.png"), "python tools/see_it_run.py  (300 players, 3 days)")

    g, b = d["generated"], d["batches"]
    f = fig(); ax = f.add_axes([0.32, 0.12, 0.6, 0.76])
    rows = [("lines written by the generator", g["lines"], C), ("bronze: lines kept as they arrived", d["bronze_rows"], A),
            ("events sent twice (generator)", g["duplicates"], C), ("broken lines (generator)", g["broken"], C),
            ("silver/rejects", b[0]["rejects"] + b[1]["rejects"], B), ("silver: unique events", d["silver_rows"], A)]
    ax.barh([r[0] for r in rows][::-1], [r[1] for r in rows][::-1], color=[r[2] for r in rows][::-1])
    ax.set_xscale("log"); ax.set_xlabel("count (log scale)")
    for i, r in enumerate(rows[::-1]):
        ax.text(r[1] * 1.08, i, f"{r[1]:,}", va="center")
    ax.set_xlim(1000, 3e7)
    f.suptitle(f"From raw lines to clean events: {g['players']:,} invented players, {g['days']} days, two batches and a rerun", size=14)
    f.savefig(out / "2-bronze-to-silver.png"); plt.close(f)

    m = d["model"]; h = m["without_fakeable"]; r = m["rule"]
    names = ["Random forest,\nall 12 features", f"Random forest,\n{len(h['features'])} timing features", "Hand rule:\nsteady kills, long session"]
    prec = [m["model"]["precision"], h["precision"], r["precision"]]
    rec = [m["model"]["recall"], h["recall"], r["recall"]]
    f = fig(); ax = f.add_axes([0.08, 0.14, 0.88, 0.72])
    x = range(3)
    ax.bar([i - 0.18 for i in x], prec, 0.34, color=A, label="precision")
    ax.bar([i + 0.18 for i in x], rec, 0.34, color=B, label="recall")
    for i in x:
        ax.text(i - 0.18, prec[i] + 0.02, f"{prec[i]:.2f}", ha="center"); ax.text(i + 0.18, rec[i] + 0.02, f"{rec[i]:.2f}", ha="center")
    ax.set_xticks(list(x), names); ax.set_ylim(0, 1.15); ax.legend(loc="upper right")
    f.suptitle(f"Finding bots among {m['test_players']} held-out players ({m['test_bots']} planted bots)", size=14)
    f.text(0.08, 0.04, "The bots are invented and planted by the generator: these scores say how well the code finds them, not real bots.", size=10, color="#555")
    f.savefig(out / "3-bot-models.png"); plt.close(f)

    mules = set(d["mules"])
    rec_ = d["report"]["receivers"][:10][::-1]
    f = fig(); ax = f.add_axes([0.2, 0.12, 0.72, 0.76])
    ax.barh([f"{x['to_player']} ({x['from_flagged']} senders)" for x in rec_], [x["gold_received"] for x in rec_],
            color=[B if x["to_player"] in mules else C for x in rec_])
    for i, x in enumerate(rec_):
        ax.text(x["gold_received"] * 1.01, i, f"{x['gold_received']:,}", va="center")
    ax.set_xlabel("gold received from players the model flagged")
    ax.set_xlim(0, max(x["gold_received"] for x in rec_) * 1.18)
    f.suptitle(f"Where flagged players' gold went: orange = one of the {len(mules)} planted mule accounts", size=14)
    f.savefig(out / "4-gold-receivers.png"); plt.close(f)

    lines = ["Rows in silver/events at each version (versionAsOf):"]
    lines += [f"  version {v}: {n:>10,}" for v, n in d["time_travel"].items()]
    lines += ["", "Delta table history:"]
    for x in d["report"]["history"]:
        mt = ", ".join(f"{k} {int(v):,}" for k, v in x["metrics"].items())
        lines.append(f"  {x['table']:<22} v{x['version']:<2} {x['operation']:<14} {mt}")
    text_png("\n".join(lines), str(out / "5-delta-history.png"), "Delta Lake history after python tools/prove.py", cols=150)
    print("wrote", sorted(p.name for p in out.glob("*.png")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
