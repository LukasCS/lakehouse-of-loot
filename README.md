# Lakehouse of Loot

The raw event logs of a small online game go through bronze, silver and gold Delta Lake tables, and a model
then looks for the bots that farm gold. The logs are dirty on purpose: lines sent twice, broken lines, two time
formats, a field that appears halfway, and events that arrive an hour or more late.

> It ran on **Delta Lake 3.3.0 on local Spark 3.5.4**, not on Databricks: Databricks itself was not used. The
> code is the Delta and Spark API that Databricks runs (`MERGE`, `OPTIMIZE ... ZORDER BY`, `versionAsOf`,
> table history, Spark MLlib), so on Databricks only the table paths change.

> **The data is invented.** The game, its zones, monsters, items, players and bots are made up by
> `lakehouse/generate.py` with a fixed seed. No real game or person is in it.

**See it:** https://lukascs.github.io/lakehouse-of-loot/ is the report page of one recorded run. It reads
`site/report.json`, which `tools/prove.py` wrote on the laptop described below. The pictures in `shots/` are
screenshots of that page in headless Chrome.

![Precision and recall of three ways to find the planted bots](shots/3-bot-models.png)

## What it does

| Layer | Delta table | What is in it |
|---|---|---|
| Bronze | `bronze/events_raw` | Every line as it arrived, with its file, date and batch. Append only. A file is read once, so running the ingest again adds nothing. |
| Silver | `silver/events` | One typed row per event: JSON parsed against a fixed schema, epoch milliseconds and ISO text turned into one timestamp, duplicates removed, then `MERGE` on `event_id`, so a copy that arrives in a later batch is skipped. `OPTIMIZE ZORDER BY player_id` afterwards. |
| Silver | `silver/rejects` | The lines that could not be read, with the reason. |
| Gold | `gold/player_daily` | One row per player and day: kills, loot, gold, chats, quests, deaths, active hours. |
| Gold | `gold/player_features` | One row per player: the 12 behaviours the model looks at. |
| Gold | `gold/economy_daily` | Gold entering and leaving the world per zone and day. |
| Gold | `gold/bot_scores` | The model's probability that each player is a bot. |

The generator plants 100 bots among 1,000 players. Plain bots kill at a steady pace for hours and pass their
gold to a few "mule" accounts. 30 % of them are disguised: they play in the evening, chat, do quests, die now
and then and sell some loot instead. 12 % of the people are "grinders" who farm one zone for hours, which is
what a hand-written bot rule catches by mistake.

Three ways to find the bots are compared on the same held-out 30 % of players:

1. A random forest (Spark MLlib, 100 trees) on all 12 features.
2. The same model on only the 6 timing features (pace, steadiness of kill gaps, hours of the day, longest
   session, days played). It leaves out the 6 features a bot owner could fake cheaply: chat, quests, deaths,
   trade partners, gold given away and zones visited.
3. A hand rule a moderator might write: steady kills and a session longer than 2 hours.

Finally the report follows the gold: which accounts received the most gold from the players the model flagged.

## Measured

`python tools/prove.py`, 2026-12-15, on a laptop with an Intel Core Ultra 9 275HX (24 cores) and 64 GB of
memory, Windows 11. Spark does not run cleanly on native Windows (it needs Hadoop's winutils), so it ran in a
Linux container under Docker Desktop, built from `tools/Dockerfile` (Python 3.12.16, OpenJDK 21.0.13), limited
to 16 of the 24 cores with `SPARK_MASTER=local[16]`:

```
docker build -t lakehouse-of-loot -f tools/Dockerfile .
docker run --rm --cpus 16 -e SPARK_MASTER="local[16]" -v "$PWD:/src:ro" lakehouse-of-loot \
  sh -c "cp -r /src /p && cd /p && python tools/prove.py"
```

The result is saved in `tools/prove-result.json` and `site/report.json`. Same seed, same logs: every count
below is equal to the first run on a 4-core Linux machine; the timings change with the machine.

| | |
|---|---:|
| Events invented (1,000 players, 5 days) | 3,173,166 |
| Lines written, in 382 files | 3,204,868 |
| Lines kept in bronze | 3,204,868 |
| Unique events in silver | 3,166,873 |
| Broken lines put in `silver/rejects` (the generator broke 6,438) | 6,438 |
| Ingest batch 1 / batch 2 / rerun: new files read | 288 / 94 / 0 |
| Copies skipped by `MERGE` because the first copy came in batch 1 | 150 |
| Rows in `silver/events` at versions 0, 1, 2, 3 (read with `versionAsOf`) | 0 / 2,497,005 / 3,166,873 / 3,166,873 |
| Silver data files before / after `OPTIMIZE ZORDER BY player_id` | 7 / 6 |
| Whole pipeline (both batches, rerun, optimize, gold, model, report), 16 Spark cores | 76.4 s |
| Inventing the logs | 24.1 s |

Bot finding, on 302 held-out players of whom 34 are bots:

| Method | AUC | Bots found | Bots missed | People flagged by mistake | Precision | Recall |
|---|---:|---:|---:|---:|---:|---:|
| Random forest, all 12 features | 1.000 | 34 | 0 | 0 | 1.000 | 1.000 |
| Random forest, 6 timing features | 0.997 | 31 | 3 | 5 | 0.861 | 0.912 |
| Hand rule | - | 18 | 16 | 0 | 1.000 | 0.529 |

The 6 accounts that received the most gold from flagged players are the 6 mules the generator planted.

**What these scores mean.** The bots and their habits were written by the same person who wrote the features,
so the perfect score of the first model says these invented bots are easy to tell apart with those features,
not that the model would find real bots. The second row is the more honest number: with the cheap-to-fake
signals taken away, 3 of 34 bots get through and 5 people are flagged by mistake.

The forest is trained on one sorted partition (`lakehouse/pipeline.py`, `train_model`). Before that, the same
seed gave a slightly different timing-only model on 16 cores (30 found, 4 missed) than on 4 cores (31 found),
because Spark draws each tree's sample per partition. With the fix, 4 and 16 cores give the same model.

## Run it

Needs Python 3.12 and Java 17 or 21 on Linux or macOS (on Windows, use `tools/Dockerfile` as above). The Delta
jars are fetched from Maven Central the first time.

```
pip install -r requirements.txt
python tools/see_it_run.py      # small game (300 players, 3 days), 14 checks, about 1 minute
python tools/prove.py           # full size, re-measures every number above, about 2 minutes
python -m pytest -q             # 6 tests
```

Then open `site/index.html` through any static server, for example `python -m http.server -d site`.

`tools/see_it_run.py` recounts the landing files in plain Python and compares: bronze keeps every line,
silver has exactly one row per unique readable event, every broken line is in rejects, a rerun adds nothing,
no `event_id` appears twice, both time formats became one column, time travel returns batch 1's rows, gold has
one row per player, both models reach their minimum AUC, and the top gold receivers are the planted mules.
It exits 0 only when all 14 pass (14 of 14 in 55 s in the container above). Its last output is in
`shots/see_it_run.txt`.

The screenshots are taken with `python tools/browser_shots.py --channel chrome` (needs `requirements-shots.txt`):
it serves `site/` on localhost, opens it in headless Chrome at 1280x800 and fails if the page logs an error.

To make the logs and run the pipeline by hand:

```
python -m lakehouse.generate --players 1000 --days 5 --seed 7 --out work/landing
python -m lakehouse.pipeline run-all --work work
```

## Tested versions

Laptop container: Python 3.12.16, OpenJDK 21.0.13, PySpark 3.5.4, delta-spark 3.3.0 (Delta Lake 3.3.0,
Scala 2.12), numpy 2.5.5, pandas 3.1.2, pytest 9.2.0 (6 passed). Screenshots: Playwright 1.66.0 with Google
Chrome, matplotlib 3.11.2 for the terminal picture. The CI workflow uses Java 17 on Ubuntu 24.04.

## Not run yet

- **On Databricks.** No Databricks workspace was used; making an account was out of scope.
- **More than one machine, or more than 1,000 players.** Everything ran in one local Spark process.
- **Databricks-only features** such as Auto Loader, Unity Catalog and Delta Live Tables. The file-by-file
  ingest here does by hand what Auto Loader would do.
- **Spark on native Windows.** The laptop runs were in a Linux container, not on Windows itself.

## Files

- `lakehouse/generate.py`: invents the logs, the true bot list (`labels.csv`) and the mule list.
- `lakehouse/pipeline.py`: bronze, silver, gold, model, report and time travel.
- `tools/see_it_run.py`, `tools/prove.py`, `tools/browser_shots.py`: the checks, the measurement, the pictures.
- `tools/Dockerfile`: the Linux container the laptop numbers were measured in.
- `tests/`: generator repeatability, parsing and rejects, idempotent ingest and `MERGE`, the new field.
- `site/`: the report page.

MIT licence.
