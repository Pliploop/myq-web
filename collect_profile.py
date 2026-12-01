#!/usr/bin/env python3
"""Collect a backwards-compatible queue snapshot and private rolling Profile history."""
import argparse
from datetime import datetime, timezone, timedelta
import json
import os
from pathlib import Path

import history
import snapshot
import telemetry


def collect(output, database, destination, user, retention_days=30):
    previous = json.loads(output.read_text()) if output.exists() else None
    if previous and previous.get("user") != user:
        previous = None
    last = (previous or {}).get("profile", {}).get("priority_sampled_at")
    now = datetime.now(timezone.utc)
    slow = not last or (now - datetime.fromisoformat(last)).total_seconds() >= 290
    accounting_at = (previous or {}).get("profile", {}).get("accounting_sampled_at")
    since = (datetime.fromisoformat(accounting_at) - timedelta(minutes=15) if accounting_at else now - timedelta(days=retention_days)).strftime("%Y-%m-%dT%H:%M:%S")
    current = snapshot.collect(user, previous)
    telemetry.collect(current, previous, slow, since)
    current["expected_interval_seconds"] = 60
    current["history"] = {"index": "history/index.json", "retention_days": retention_days}
    db = history.open_db(database)
    existing_user = db.execute("SELECT value FROM settings WHERE key='user'").fetchone()
    if existing_user and existing_user[0] != user:
        raise ValueError("History database belongs to a different user")
    previous_t = history.stamp(previous["generated_at"]) if previous else None
    t = history.record(db, current)
    db.commit()
    history.export(db, destination, retention_days, changed_since=previous_t or t)
    db.close()
    # Outcomes live in their own history export; do not enlarge the queue snapshot.
    current["profile"].pop("outcomes", None)
    history.atomic_json(output, current)
    print(f"Saved queue and Profile history for {len(current['jobs'])} jobs; {len(current['profile']['errors'])} unavailable sources")
    return current


def main():
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--database", type=Path, required=True)
    p.add_argument("--history", type=Path, required=True)
    p.add_argument("--user", default=os.environ.get("USER"))
    p.add_argument("--retention-days", type=int, default=30, choices=[7, 14, 30, 60, 90])
    a = p.parse_args()
    if not a.user:
        p.error("--user is required")
    collect(a.output, a.database, a.history, a.user, a.retention_days)


if __name__ == "__main__":
    main()
