Lakehouse of Loot - bronze, silver and gold Delta Lake tables over dirty game logs, with a bot-finding model | Delta Lake, Apache Spark (PySpark, Spark MLlib), Python, GitHub Actions

- Built a bronze, silver and gold lakehouse on Delta Lake over 3.2 million invented game-log lines with duplicates, broken lines and two time formats: silver holds exactly the 3,166,873 unique readable events, all 6,438 broken lines land in a rejects table, and a rerun adds 0 rows.
- Made the ingest incremental and idempotent with Delta MERGE, OPTIMIZE ZORDER and time travel; the whole pipeline, model included, runs in 76 s on 16 Spark cores of a 24-core laptop.
- Trained a Spark MLlib random forest on 12 player-behaviour features; on held-out players it found 31 of 34 planted bots using timing features alone, against 18 of 34 for a hand-written rule, and traced the bots' gold to all 6 planted mule accounts.

Skills: Delta Lake (MERGE, OPTIMIZE ZORDER, time travel, table history), medallion architecture, PySpark, Spark MLlib, data quality checks, feature engineering, Python, CI.
