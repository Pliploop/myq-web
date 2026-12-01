#!/usr/bin/env python3
"""Private rolling history, bounded browser exports, and optional Git backfill."""
import argparse
from datetime import datetime, timezone, timedelta
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile

from telemetry import array_count, gpu_count, held

SCHEMA = 1
JOB_FIELDS = ["t", "state", "priority", "higher", "tied", "gpu_percent", "gpu_memory_bytes",
              "cpu_percent", "rss_bytes", "gpu_peak_percent", "gpu_memory_peak_bytes", "cpus", "gpus",
              "gpu_power_watts", "gpu_temperature_c"]


def stamp(value):
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).replace(tzinfo=timezone.utc).timestamp())


def iso(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


def open_db(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=30)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
      CREATE TABLE IF NOT EXISTS samples(t INTEGER PRIMARY KEY, payload TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, t INTEGER NOT NULL, metadata TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS points(id TEXT, t INTEGER, payload TEXT NOT NULL, PRIMARY KEY(id,t));
      CREATE INDEX IF NOT EXISTS points_time ON points(t);
      CREATE TABLE IF NOT EXISTS outcomes(id TEXT, start TEXT, t INTEGER, payload TEXT NOT NULL, PRIMARY KEY(id,start));
      CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
    """)
    os.chmod(path, 0o600)
    return db


def compact(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def average(values):
    values = [v for v in values if v is not None]
    return round(sum(values) / len(values), 3) if values else None


def summarize(jobs):
    result = {"running": 0, "waiting": 0, "held": 0, "cpus": 0, "gpus": 0,
              "gpu_percent": None, "gpu_observed": 0, "cpu_percent": None,
              "rss_bytes": None, "gpu_memory_bytes": None, "gpu_peak_percent": None,
              "gpu_memory_peak_bytes": None, "gpu_power_watts": None, "gpu_temperature_c": None}
    gpu, cpu = [], []
    ram, vram, peak, mempeak, power, temperature = [], [], [], [], [], []
    for job in jobs:
        count = array_count(job["id"])
        active = job["state"] in ("RUNNING", "COMPLETING")
        if active:
            result["running"] += count
            cores, cards = job.get("cpus", 0), gpu_count(job)
            result["cpus"] += cores
            result["gpus"] += cards
            usage, gpu_usage = job.get("resources", {}), job.get("gpu_usage", {})
            if usage.get("gpu_util_percent") is not None:
                gpu.append((usage["gpu_util_percent"], cards))
                result["gpu_observed"] += cards
            if usage.get("cpu_percent") is not None:
                cpu.append((usage["cpu_percent"], cores))
            for target, source, key in [(ram, usage, "rss_bytes"), (vram, usage, "gpu_memory_bytes"),
                                        (peak, gpu_usage, "util_peak_percent"), (mempeak, gpu_usage, "memory_peak_bytes"),
                                        (power, usage, "gpu_power_watts"), (temperature, usage, "gpu_temperature_c")]:
                if source.get(key) is not None:
                    target.append(source[key])
        elif job["state"] in ("PENDING", "CONFIGURING"):
            result["held" if held(job) else "waiting"] += count
    for key, values in [("gpu_percent", gpu), ("cpu_percent", cpu)]:
        divisor = sum(n for _, n in values)
        result[key] = round(sum(v * n for v, n in values) / divisor, 3) if divisor else None
    for key, values in [("rss_bytes", ram), ("gpu_memory_bytes", vram), ("gpu_power_watts", power)]:
        result[key] = sum(values) if values else None
    for key, values in [("gpu_peak_percent", peak), ("gpu_memory_peak_bytes", mempeak), ("gpu_temperature_c", temperature)]:
        result[key] = max(values) if values else None
    return result


def record(db, snapshot, imported=False):
    t = stamp(snapshot["generated_at"])
    jobs = [j for j in snapshot["jobs"] if j["state"] != "LEFT_QUEUE"]
    partitions = sorted({j["partition"] for j in jobs})
    profile = snapshot.get("profile", {})
    payload = {"t": t, "totals": summarize(jobs),
               "partitions": {p: summarize([j for j in jobs if j["partition"] == p]) for p in partitions},
               "associations": profile.get("associations"), "priority_sampled_at": profile.get("priority_sampled_at"),
               "source": "backfill" if imported else "collector", "errors": profile.get("errors", []),
               "expected_interval_seconds": snapshot.get("expected_interval_seconds", 300 if imported else 60)}
    # A live observation wins over a historical import at the same second.
    verb = "IGNORE" if imported else "REPLACE"
    db.execute(f"INSERT OR {verb} INTO samples VALUES(?,?)", (t, compact(payload)))
    for job in jobs:
        metadata = {k: job.get(k) for k in ("id", "name", "partition", "account", "cpus", "nodes", "gres", "reason", "priority_factors", "queue_priority")}
        db.execute("INSERT INTO jobs VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET t=excluded.t, metadata=excluded.metadata WHERE excluded.t >= jobs.t",
                   (job["id"], t, compact(metadata)))
        r, g, q = job.get("resources", {}), job.get("gpu_usage", {}), job.get("queue_priority", {})
        active = job["state"] in ("RUNNING", "COMPLETING")
        point = [t, job["state"], job.get("priority"), q.get("higher"), q.get("tied"),
                 r.get("gpu_util_percent"), r.get("gpu_memory_bytes"), r.get("cpu_percent"), r.get("rss_bytes"),
                 g.get("util_peak_percent"), g.get("memory_peak_bytes"), job.get("cpus") if active else 0, gpu_count(job) if active else 0,
                 r.get("gpu_power_watts"), r.get("gpu_temperature_c")]
        # Sparse pending points preserve changes and a 15-minute heartbeat.
        before = db.execute("SELECT t,payload FROM points WHERE id=? ORDER BY t DESC LIMIT 1", (job["id"],)).fetchone()
        if before and before[0] <= t and point[1] == "PENDING" and t - before[0] < 900 and json.loads(before[1])[1:] == point[1:]:
            continue
        db.execute(f"INSERT OR {verb} INTO points VALUES(?,?,?)", (job["id"], t, compact(point)))
    for outcome in profile.get("outcomes") or []:
        try:
            ended = stamp(outcome["end"])
        except ValueError:
            continue
        db.execute("INSERT OR REPLACE INTO outcomes VALUES(?,?,?,?)", (outcome["id"], outcome["start"], ended, compact(outcome)))
    db.execute("INSERT OR REPLACE INTO settings VALUES('user',?)", (snapshot["user"],))
    return t


def atomic_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = compact(data) + "\n"
    if path.exists() and path.read_text() == raw:
        return
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".history-")
    try:
        with os.fdopen(fd, "w") as stream:
            stream.write(raw)
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)


def rollup(samples, interval=900):
    buckets = {}
    durations = {}
    for i, sample in enumerate(samples):
        delta = samples[i+1]["t"] - sample["t"] if i+1 < len(samples) else 0
        expected = sample.get("expected_interval_seconds", 300 if sample.get("source") == "backfill" else 60)
        durations[sample["t"]] = delta if 0 <= delta <= expected*1.5 else 0
    for sample in samples:
        buckets.setdefault(sample["t"] // interval * interval, []).append(sample)
    result = []
    for t, items in sorted(buckets.items()):
        sample = {"t": t, "associations": items[-1].get("associations"),
                  "priority_sampled_at": items[-1].get("priority_sampled_at"), "partitions": {},
                  "source": items[-1].get("source"), "n": len(items),
                  "first": items[0]["t"], "last": items[-1]["t"], "errors": items[-1].get("errors", [])}
        coverage = sum(min(durations[s["t"]], t+interval-s["t"]) for s in items)
        for partition in [None] + sorted({p for s in items for p in s["partitions"]}):
            values = [s["totals"] if partition is None else s["partitions"].get(partition) for s in items]
            values = [v for v in values if v is not None]
            totals = {k: average([v.get(k) for v in values]) for k in values[0]} if values else {}
            totals["coverage_seconds"] = coverage
            if coverage:
                for key in ("gpus", "cpus"):
                    weighted = [(s["totals"] if partition is None else s["partitions"].get(partition),
                                 min(durations[s["t"]], t+interval-s["t"])) for s in items]
                    weighted = [(v[key], dt) for v, dt in weighted if v is not None]
                    denominator = sum(dt for _, dt in weighted)
                    if denominator:
                        totals[key] = round(sum(v*dt for v, dt in weighted)/denominator, 5)
            for key in ("gpu_peak_percent", "gpu_memory_peak_bytes", "gpu_temperature_c"):
                numbers = [v[key] for v in values if v.get(key) is not None]
                totals[key] = max(numbers) if numbers else None
            if partition is None:
                sample["totals"] = totals
            else:
                sample["partitions"][partition] = totals
        result.append(sample)
    return result


def export(db, destination, retention_days=30, changed_since=None, full=False):
    destination = Path(destination)
    last = db.execute("SELECT MAX(t) FROM samples").fetchone()[0]
    if last is None:
        return
    cutoff = max(int(datetime.now(timezone.utc).timestamp()) - retention_days * 86400, 0)
    db.execute("DELETE FROM samples WHERE t < ?", (cutoff,))
    db.execute("DELETE FROM points WHERE t < ?", (cutoff,))
    db.execute("DELETE FROM jobs WHERE t < ?", (cutoff,))
    db.execute("DELETE FROM outcomes WHERE t < ?", (cutoff,))
    user = db.execute("SELECT value FROM settings WHERE key='user'").fetchone()[0]
    dates = [r[0] for r in db.execute("SELECT DISTINCT strftime('%Y-%m-%d',t,'unixepoch') FROM samples ORDER BY t")]
    latest = datetime.fromtimestamp(last, timezone.utc)
    dirty = set(dates if full else [latest.strftime("%Y-%m-%d"), (latest-timedelta(days=1)).strftime("%Y-%m-%d"), dates[0]]) & set(dates)
    # Minute data is exported for the latest 48 hours; the DB retains raw data for the full window.
    hours = [r[0] for r in db.execute("SELECT DISTINCT strftime('%Y-%m-%dT%H',t,'unixepoch') FROM samples WHERE t >= ? ORDER BY t", (max(cutoff, last-48*3600),))]
    for hour in hours if full else hours[-2:]:
        start = stamp(hour + ":00:00+00:00")
        samples = [json.loads(r[0]) for r in db.execute("SELECT payload FROM samples WHERE t>=? AND t<? ORDER BY t", (start, start+3600))]
        atomic_json(destination / "raw" / (hour + ".json"), {"schema_version": SCHEMA, "user": user, "interval_seconds": 60, "samples": samples})
    for date in sorted(dirty):
        start = stamp(date + "T00:00:00+00:00")
        samples = [json.loads(r[0]) for r in db.execute("SELECT payload FROM samples WHERE t>=? AND t<? ORDER BY t", (start, start+86400))]
        atomic_json(destination / "daily" / (date + ".json"), {"schema_version": SCHEMA, "user": user, "interval_seconds": 900, "samples": rollup(samples)})
    job_rows = db.execute("SELECT id,t,metadata FROM jobs ORDER BY t DESC").fetchall()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    prior_export = db.execute("SELECT value FROM settings WHERE key='export_day'").fetchone()
    refresh_retention = full or not prior_export or prior_export[0] != today
    catalog = []
    for job_id, seen, metadata in job_rows:
        if not all(c in "0123456789_[]%,-:" for c in job_id):
            continue
        meta = json.loads(metadata)
        catalog.append({"id": job_id, "name": meta.get("name"), "partition": meta.get("partition"),
                        "account": meta.get("account"), "last_seen": seen})
        path = destination / "jobs" / (job_id + ".json")
        if refresh_retention or seen >= (changed_since or last):
            points = [json.loads(r[0]) for r in db.execute("SELECT payload FROM points WHERE id=? ORDER BY t", (job_id,))]
            atomic_json(path, {"schema_version": SCHEMA, "user": user, "job": meta, "fields": JOB_FIELDS, "points": points})
    outcomes = [json.loads(r[0]) for r in db.execute("SELECT payload FROM outcomes ORDER BY t")]
    atomic_json(destination / "outcomes.json", {"schema_version": SCHEMA, "user": user, "jobs": outcomes})
    first = db.execute("SELECT MIN(t) FROM samples").fetchone()[0]
    atomic_json(destination / "index.json", {"schema_version": SCHEMA, "user": user, "updated_at": iso(last),
                "retention_days": retention_days, "first_sample": first, "last_sample": last,
                "days": dates, "hours": hours, "jobs": catalog,
                "raw_interval_seconds": 60, "summary_interval_seconds": 900})
    db.execute("INSERT OR REPLACE INTO settings VALUES('export_day',?)", (today,))
    # Only remove generated paths outside the active rolling export, never arbitrary files.
    for folder, keep in [("daily", set(dates)), ("raw", set(hours)), ("jobs", {j["id"] for j in catalog})]:
        for path in (destination / folder).glob("*.json"):
            if path.stem not in keep:
                path.unlink()
    db.commit()


def backfill(db, repository, days):
    since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
    revisions = subprocess.check_output(["git", "-C", str(repository), "log", "--since="+since,
                                         "--reverse", "--format=%H", "--", "snapshot.json"], text=True).splitlines()
    # Feed a file instead of a pipe to avoid a producer/consumer deadlock on long histories.
    with tempfile.TemporaryFile() as requests:
        requests.write("".join(r + ":snapshot.json\n" for r in revisions).encode())
        requests.seek(0)
        process = subprocess.Popen(["git", "-C", str(repository), "cat-file", "--batch"], stdin=requests, stdout=subprocess.PIPE)
        count = 0
        for _ in revisions:
            header = process.stdout.readline().split()
            if len(header) != 3 or header[1] != b"blob":
                continue
            raw = process.stdout.read(int(header[2]))
            process.stdout.read(1)
            data = json.loads(raw)
            record(db, data, imported=True)
            count += 1
            if count % 250 == 0:
                db.commit()
                print(f"Imported {count}/{len(revisions)} snapshots", flush=True)
        if process.wait() != 0:
            raise RuntimeError("Git history import failed")
    db.commit()
    print(f"Imported {count} snapshots", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--destination", type=Path, required=True)
    parser.add_argument("--snapshot", type=Path)
    parser.add_argument("--backfill", type=Path)
    parser.add_argument("--rebuild", action="store_true", help="Re-export all retained browser history from the database")
    parser.add_argument("--retention-days", type=int, default=30, choices=[7, 14, 30, 60, 90])
    args = parser.parse_args()
    db = open_db(args.database)
    if args.backfill:
        backfill(db, args.backfill, args.retention_days)
    if args.snapshot:
        record(db, json.loads(args.snapshot.read_text()))
    export(db, args.destination, args.retention_days, full=bool(args.backfill or args.rebuild))
    db.close()


if __name__ == "__main__":
    main()
