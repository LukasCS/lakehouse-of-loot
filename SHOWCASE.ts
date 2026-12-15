  {
    slug: 'lakehouse-of-loot',
    row: 39,
    skill: 'Databricks',
    name: 'Lakehouse of Loot',
    tagline: 'Dirty game logs in, clean Delta tables and a bot list out.',
    summary: [
      'The invented logs of a small online game (3.2 million lines, with copies, broken lines, two time formats and late arrivals) go through bronze, silver and gold Delta Lake tables. Silver keeps exactly one row per real event, broken lines are kept aside with a reason, and running the ingest again changes nothing.',
      'A Spark MLlib model then looks for the 100 planted bots. With only timing features it finds 31 of 34 held-out bots, against 18 for a hand-written rule, and the gold the flagged players sent away leads to the 6 planted mule accounts. It runs on Delta Lake on local Spark; Databricks itself was not used.',
    ],
    kinds: ['backend', 'game'],
    stack: ['Delta Lake 3.3', 'Apache Spark 3.5 (PySpark, MLlib)', 'Python', 'GitHub Actions'],
    live: { url: 'https://lukascs.github.io/lakehouse-of-loot/', label: 'Open the run report', embed: true },
    checks: ['14 of 14 checks: every layer recounted in plain Python from the raw files, rerun adds nothing, time travel, planted mules found.', 'Full-size run: 3,204,868 lines in, 3,166,873 unique events out, 6,438 rejects, 76.4 s on 16 Spark cores (laptop, Linux container).', '6 tests: repeatable generator, parsing and rejects, idempotent ingest and MERGE, a field that appears halfway.'],
    shots: [
      { file: 'lakehouse-of-loot-1', alt: 'Precision and recall of three ways to find the planted bots: all features, timing features only, and a hand rule.' },
    ],
  },
