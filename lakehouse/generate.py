"""Invent the event logs of a small online game, with bots hidden among the players.

python -m lakehouse.generate --players 1000 --days 5 --out work/landing

Every line is one JSON event, written the way a game's log shipper would write it: one file per server and hour,
in arrival order. The logs are made dirty on purpose, because cleaning them is the point of the silver layer:

- about 1 in 100 events is sent twice (at-least-once delivery),
- about 2 in 1,000 lines are broken (cut off, or not JSON),
- the old client (version 1) writes time as epoch milliseconds, the new one as ISO text,
- from day 3 on, events carry a new field, client_version,
- some events arrive late, in a file of a later hour.

The world, its zones, monsters and items are invented for this project. The true bot list is written to
labels.csv beside the logs, as a moderation team's list of confirmed bots would be.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import math
import random
import uuid
from collections import defaultdict
from pathlib import Path

ZONES = {
    "Saltmarsh": ["mire crab", "reed stalker", "bog wisp"],
    "Emberfall": ["cinder hound", "ash golem", "slag beetle"],
    "Glasswood": ["shard elk", "prism moth", "glass viper"],
    "Hollow Peaks": ["cliff harpy", "frost ram", "stone warden"],
    "Sunken Vault": ["vault keeper", "drowned knight", "coin mimic"],
}
RARITY = [("common", 0.78), ("uncommon", 0.17), ("rare", 0.045), ("epic", 0.005)]
ITEMS = {
    "common": ["bent nail", "wet pelt", "cracked fang", "ash dust"],
    "uncommon": ["ember core", "glass shard", "marsh pearl"],
    "rare": ["warden sigil", "prism wing", "harpy crest"],
    "epic": ["crown of tides", "heart of the forge"],
}
CHAT = ["anyone for the vault?", "lfg", "ty", "nice drop", "where is the elk spawn", "brb", "gg", "wts ember core",
        "how do i get to the peaks", "lol"]
EPOCH = dt.datetime(2026, 11, 2, tzinfo=dt.timezone.utc)  # day 1 of the invented logs
SERVERS = ["eu-1", "eu-2", "sa-1"]


class Writer:
    """Collects events into (server, hour) files, makes the deliberate dirt, writes JSON lines."""

    def __init__(self, rng: random.Random, days: int):
        self.rng = rng
        self.days = days
        self.files: dict[tuple[str, int], list[str]] = defaultdict(list)
        self.stats = defaultdict(int)

    def emit(self, server: str, t: float, ev: dict) -> None:
        day = int(t // 86400) + 1
        ev = dict(ev, event_id=str(uuid.UUID(int=self.rng.getrandbits(128))), server=server)
        old_client = ev.pop("_old_client")
        stamp = EPOCH + dt.timedelta(seconds=t)
        if old_client:
            ev["ts"] = int(stamp.timestamp() * 1000)  # epoch milliseconds
        else:
            ev["ts"] = stamp.isoformat(timespec="milliseconds").replace("+00:00", "Z")
            if day >= 3:
                ev["client_version"] = self.rng.choice(["2.4.1", "2.4.2"])
        hour = int(t // 3600)
        if self.rng.random() < 0.004 and hour + 1 < self.days * 24:  # arrives late, in a later hour's file
            hour += self.rng.randint(1, 3)
            self.stats["late"] += 1
        line = json.dumps(ev, separators=(",", ":"))
        self.files[(server, hour)].append(line)
        self.stats["events"] += 1
        if self.rng.random() < 0.01:  # sent twice
            self.files[(server, min(hour + self.rng.randint(0, 1), self.days * 24 - 1))].append(line)
            self.stats["duplicates"] += 1

    def write(self, out: Path) -> None:
        out.mkdir(parents=True, exist_ok=True)
        for (server, hour), lines in sorted(self.files.items()):
            day, hh = divmod(hour, 24)
            date = (EPOCH + dt.timedelta(days=day)).date().isoformat()
            final = []
            for line in lines:
                r = self.rng.random()
                if r < 0.001:
                    final.append(line[: self.rng.randint(5, len(line) - 5)])  # cut off
                    self.stats["broken"] += 1
                elif r < 0.002:
                    final.append("<<garbled " + line[:12] + ">>")
                    self.stats["broken"] += 1
                else:
                    final.append(line)
            path = out / f"date={date}" / f"{server}-{hh:02d}.jsonl"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("\n".join(final) + "\n")


def pick_rarity(rng: random.Random, luck: float = 1.0) -> str:
    r = rng.random() / luck
    acc = 0.0
    for name, p in RARITY:
        acc += p
        if r < acc:
            return name
    return "common"


def human_day(w: Writer, rng: random.Random, pid: str, day: int, profile: dict) -> None:
    sessions = rng.choices([0, 1, 2, 3], weights=profile["sessions"])[0]
    for _ in range(sessions):
        # Evenings in the player's time zone are busiest.
        local_peak = rng.gauss(20.5, 2.5) - profile["utc_offset"]
        start = (day - 1) * 86400 + (local_peak % 24) * 3600
        length = rng.lognormvariate(math.log(profile["session_min"] * 60), 0.6)
        server = profile["server"]
        t = start
        w.emit(server, t, {"type": "login", "player_id": pid, "_old_client": profile["old"]})
        zone = rng.choice(profile["zones"])
        cut = profile["mix"]  # where kill, move, chat, quest, trade, death and vendor end in [0, 1)
        end = start + length
        while t < end:
            t += rng.lognormvariate(math.log(profile["pace"]), profile["spread"])  # irregular gaps
            x = rng.random()
            if x < cut[0]:
                mob = rng.choice(ZONES[zone])
                w.emit(server, t, {"type": "kill", "player_id": pid, "zone": zone, "mob": mob, "_old_client": profile["old"]})
                if rng.random() < 0.55:
                    rar = pick_rarity(rng)
                    w.emit(server, t + 0.4, {"type": "loot", "player_id": pid, "zone": zone, "item": rng.choice(ITEMS[rar]),
                                             "rarity": rar, "gold": rng.randint(1, 30), "_old_client": profile["old"]})
            elif x < cut[1]:
                zone = rng.choice(list(ZONES))
                w.emit(server, t, {"type": "move", "player_id": pid, "zone": zone, "_old_client": profile["old"]})
            elif x < cut[2]:
                w.emit(server, t, {"type": "chat", "player_id": pid, "zone": zone, "text": rng.choice(CHAT), "_old_client": profile["old"]})
            elif x < cut[3]:
                w.emit(server, t, {"type": "quest_complete", "player_id": pid, "zone": zone,
                                   "gold": rng.randint(50, 400), "_old_client": profile["old"]})
            elif x < cut[4]:
                w.emit(server, t, {"type": "trade", "player_id": pid, "to_player": rng.choice(profile["friends"]),
                                   "gold": rng.randint(5, 300), "_old_client": profile["old"]})
            elif x < cut[5]:
                w.emit(server, t, {"type": "death", "player_id": pid, "zone": zone, "_old_client": profile["old"]})
            elif x < cut[6]:
                w.emit(server, t, {"type": "vendor_buy", "player_id": pid, "zone": zone, "gold": -rng.randint(10, 250),
                                   "_old_client": profile["old"]})
        w.emit(server, end, {"type": "logout", "player_id": pid, "_old_client": profile["old"]})


def bot_day(w: Writer, rng: random.Random, pid: str, day: int, profile: dict) -> None:
    # Bots play long shifts at any hour, loop one zone, kill at a steady pace and pass gold to a mule.
    shifts = rng.choice([1, 2])
    for s in range(shifts):
        if profile["evening"]:  # a disguised bot runs when its owner would play: in the evening
            start = (day - 1) * 86400 + ((rng.gauss(20.5, 2.0) - profile["utc_offset"]) % 24) * 3600
        else:
            start = (day - 1) * 86400 + rng.uniform(0, 24) * 3600 * (s + 1) / shifts * 0.9
        length = rng.uniform(2, 6) * 3600 * profile["stamina"]
        server = profile["server"]
        zone = profile["zone"]
        t = start
        w.emit(server, t, {"type": "login", "player_id": pid, "_old_client": profile["old"]})
        gold_held = 0
        while t < start + length:
            t += max(1.0, rng.gauss(profile["pace"], profile["pace"] * profile["jitter"]))  # steady gaps
            mob = ZONES[zone][int(t / 7) % 3]
            w.emit(server, t, {"type": "kill", "player_id": pid, "zone": zone, "mob": mob, "_old_client": profile["old"]})
            if rng.random() < 0.6:
                rar = pick_rarity(rng)
                g = rng.randint(1, 30)
                gold_held += g
                w.emit(server, t + 0.4, {"type": "loot", "player_id": pid, "zone": zone, "item": rng.choice(ITEMS[rar]),
                                         "rarity": rar, "gold": g, "_old_client": profile["old"]})
            if rng.random() < profile["humanlike"]:  # a disguised bot says something or wanders off
                y = rng.random()
                if y < 0.4:
                    w.emit(server, t + 1, {"type": "chat", "player_id": pid, "zone": zone, "text": rng.choice(CHAT), "_old_client": profile["old"]})
                elif y < 0.6:
                    w.emit(server, t + 1, {"type": "quest_complete", "player_id": pid, "zone": zone,
                                           "gold": rng.randint(50, 400), "_old_client": profile["old"]})
                else:
                    w.emit(server, t + 1, {"type": "move", "player_id": pid, "zone": rng.choice(list(ZONES)), "_old_client": profile["old"]})
            if gold_held > 1500 and profile["mule_rate"] < rng.random():
                w.emit(server, t + 2, {"type": "vendor_buy", "player_id": pid, "zone": zone, "gold": -gold_held // 2,
                                       "_old_client": profile["old"]})
                gold_held //= 2
            elif gold_held > 1500:
                w.emit(server, t + 2, {"type": "trade", "player_id": pid, "to_player": profile["mule"], "gold": gold_held,
                                       "_old_client": profile["old"]})
                gold_held = 0
            if rng.random() < profile["death_rate"]:
                w.emit(server, t + 3, {"type": "death", "player_id": pid, "zone": zone, "_old_client": profile["old"]})
        w.emit(server, t, {"type": "logout", "player_id": pid, "_old_client": profile["old"]})


def generate(players: int, days: int, bot_share: float, seed: int, out: Path) -> dict:
    rng = random.Random(seed)
    w = Writer(rng, days)
    ids = [f"p{n:05d}" for n in range(players)]
    n_bots = round(players * bot_share)
    bots = set(rng.sample(ids, n_bots))
    humans = [p for p in ids if p not in bots]
    mules = rng.sample(humans, max(1, n_bots // 15))  # bots pass gold to a few accounts that look human
    for pid in ids:
        server = rng.choice(SERVERS)
        old = rng.random() < 0.3
        if pid in bots:
            disguised = rng.random() < 0.3
            profile = {"server": server, "old": old, "zone": rng.choice(list(ZONES)), "mule": rng.choice(mules),
                       "pace": rng.uniform(8, 18), "jitter": rng.uniform(0.25, 0.6) if disguised else rng.uniform(0.03, 0.15),
                       "humanlike": rng.uniform(0.05, 0.2) if disguised else 0.0, "stamina": rng.uniform(0.5, 1.0) if disguised else 1.0,
                       "evening": disguised, "death_rate": rng.uniform(0.01, 0.04) if disguised else 0.002, "utc_offset": rng.choice([0, 1, 3, 4, 5]),
                       "mule_rate": rng.uniform(0.0, 0.5) if disguised else 1.0}
            for day in range(1, days + 1):
                if rng.random() < 0.9:
                    bot_day(w, rng, pid, day, profile)
        else:
            kind = rng.choices(["casual", "regular", "grinder"], weights=[55, 33, 12])[0]
            profile = {"server": server, "old": old, "utc_offset": rng.choice([0, 1, 3, 4, 5]),
                       "sessions": {"casual": [3, 5, 2, 0], "regular": [1, 3, 4, 2], "grinder": [0, 4, 3, 0]}[kind],
                       "session_min": {"casual": rng.uniform(15, 45), "regular": rng.uniform(45, 120),
                                       "grinder": rng.uniform(120, 240)}[kind],
                       "pace": rng.uniform(8, 25), "friends": rng.sample(ids, 3),
                       # Grinders farm one zone for hours at a fairly even pace: the people a bot rule hits by mistake.
                       "spread": rng.uniform(0.2, 0.4) if kind == "grinder" else 0.9,
                       "zones": rng.sample(list(ZONES), 1 if kind == "grinder" else rng.randint(1, 4)),
                       "mix": [0.80, 0.82, 0.87, 0.89, 0.91, 0.94, 0.97] if kind == "grinder"
                       else [0.50, 0.62, 0.80, 0.86, 0.90, 0.93, 0.96]}
            for day in range(1, days + 1):
                human_day(w, rng, pid, day, profile)
    w.write(out)
    labels = out.parent / "labels.csv"
    with labels.open("w", newline="") as f:
        cw = csv.writer(f)
        cw.writerow(["player_id", "is_bot"])
        for pid in ids:
            cw.writerow([pid, int(pid in bots)])
    with (out.parent / "mules.csv").open("w", newline="") as f:
        cw = csv.writer(f)
        cw.writerow(["player_id"])
        cw.writerows([m] for m in sorted(mules))
    stats = dict(w.stats, players=players, bots=n_bots, mules=len(mules), days=days, seed=seed,
                 files=len(w.files), lines=sum(len(v) for v in w.files.values()))
    (out.parent / "generated.json").write_text(json.dumps(stats, indent=1))
    return stats


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--players", type=int, default=1000)
    ap.add_argument("--days", type=int, default=5)
    ap.add_argument("--bot-share", type=float, default=0.10)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--out", default="work/landing")
    a = ap.parse_args()
    stats = generate(a.players, a.days, a.bot_share, a.seed, Path(a.out))
    print(json.dumps(stats))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
