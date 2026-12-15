import json

from lakehouse import pipeline as P


def write(landing, date, name, lines):
    d = landing / f"date={date}"
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_text("\n".join(lines) + "\n")


def ev(i, **kw):
    e = {"event_id": f"e{i}", "type": "kill", "player_id": "p1", "server": "eu-1",
         "ts": "2026-11-02T10:00:00.000Z", "zone": "Saltmarsh", "mob": "mire crab"}
    e.update(kw)
    return json.dumps(e)


def test_parse_sorts_good_lines_from_rejects(spark):
    lines = [ev(1), ev(2, ts=1793613600000), ev(3, type="dance"), ev(4, ts="yesterday"),
             '{"event_id": "e5", "type": "kill"', "<<garbled>>", ev(6, player_id=None)]
    raw = spark.createDataFrame([(x, "f", 1, None) for x in lines], "value string, source_file string, batch_id int, ingested_at timestamp")
    good, rejects = P.parse_events(raw)
    assert sorted(r.event_id for r in good.collect()) == ["e1", "e2"]
    reasons = sorted(r.reject_reason for r in rejects.collect())
    assert reasons == ["no player", "no usable time", "not readable as an event", "not readable as an event", "unknown event type"]
    times = {r.event_id: r.event_ts.isoformat() for r in good.collect()}
    assert times["e2"].startswith("2026-11-02 10:00:00") or times["e2"].startswith("2026-11-02T10:00:00")


def test_ingest_and_merge_are_idempotent(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    write(landing, "2026-11-02", "eu-1-10.jsonl", [ev(1), ev(2), ev(2), "broken"])
    write(landing, "2026-11-03", "eu-1-00.jsonl", [ev(2), ev(3, ts="2026-11-03T00:10:00.000Z")])
    b1 = P.ingest_bronze(spark, landing, lake, "2026-11-02", 1)
    s1 = P.build_silver(spark, lake, 1)
    assert (b1["new_files"], b1["lines"]) == (1, 4)
    assert (s1["duplicates_in_batch"], s1["rejects"], s1["merge_inserted"]) == (1, 1, 2)
    b2 = P.ingest_bronze(spark, landing, lake, "9999-12-31", 2)
    s2 = P.build_silver(spark, lake, 2)
    assert (b2["new_files"], s2["merge_inserted"], s2["merge_already_there"]) == (1, 1, 1)
    assert P.ingest_bronze(spark, landing, lake, "9999-12-31", 3)["new_files"] == 0
    silver = spark.read.format("delta").load(str(lake / "silver/events"))
    assert sorted(r.event_id for r in silver.collect()) == ["e1", "e2", "e3"]


def test_schema_change_is_absorbed(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    write(landing, "2026-11-02", "a.jsonl", [ev(1)])
    write(landing, "2026-11-04", "b.jsonl", [ev(2, ts="2026-11-04T08:00:00.000Z", client_version="2.4.1")])
    for i, until in ((1, "2026-11-02"), (2, "9999-12-31")):
        P.ingest_bronze(spark, landing, lake, until, i)
        P.build_silver(spark, lake, i)
    rows = {r.event_id: r.client_version for r in spark.read.format("delta").load(str(lake / "silver/events")).collect()}
    assert rows == {"e1": None, "e2": "2.4.1"}
