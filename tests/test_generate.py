import json

from lakehouse.generate import generate


def files(root):
    return {p.relative_to(root).as_posix(): p.read_text() for p in sorted(root.rglob("*.jsonl"))}


def test_same_seed_same_logs(tmp_path):
    a = generate(40, 2, 0.1, 3, tmp_path / "a" / "landing")
    b = generate(40, 2, 0.1, 3, tmp_path / "b" / "landing")
    assert a == b
    assert files(tmp_path / "a" / "landing") == files(tmp_path / "b" / "landing")


def test_both_time_formats_and_new_field(tmp_path):
    generate(60, 3, 0.1, 5, tmp_path / "landing")
    ts_kinds, versions = set(), 0
    for p in (tmp_path / "landing").rglob("*.jsonl"):
        for line in p.read_text().splitlines():
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            ts_kinds.add(type(ev["ts"]).__name__)
            versions += "client_version" in ev
    assert ts_kinds == {"int", "str"}
    assert versions > 0


def test_labels_and_mules(tmp_path):
    stats = generate(100, 1, 0.1, 9, tmp_path / "landing")
    rows = (tmp_path / "labels.csv").read_text().splitlines()[1:]
    assert len(rows) == 100
    assert sum(r.endswith(",1") for r in rows) == stats["bots"] == 10
    mules = (tmp_path / "mules.csv").read_text().splitlines()[1:]
    bots = {r.split(",")[0] for r in rows if r.endswith(",1")}
    assert mules and not (set(mules) & bots)
