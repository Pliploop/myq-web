#!/usr/bin/env python3
"""Upgrade only this publisher's existing cron entry, on its existing login host."""
from datetime import datetime, timezone
from pathlib import Path
import socket
import subprocess


def main():
    host = socket.gethostname().split(".")[0]
    if host not in ("login-01", "login-02", "login-03"):
        return
    current = subprocess.run(["crontab", "-l"], capture_output=True, text=True, timeout=5)
    if current.returncode:
        return
    lines, changed = [], False
    for line in current.stdout.splitlines():
        if line.rstrip().endswith("# myq-snapshot-publisher") and "publish_snapshot.sh" in line:
            parts = line.split(None, 5)
            if len(parts) == 6 and parts[:5] != ["*"] * 5:
                line = "* * * * * " + parts[5].replace("timeout 180s", "timeout 110s")
                changed = True
        lines.append(line)
    if not changed:
        return
    backup = Path(__file__).parent / ".local" / ("crontab-before-profile-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + ".txt")
    backup.parent.mkdir(parents=True, exist_ok=True)
    backup.write_text(current.stdout)
    backup.chmod(0o600)
    subprocess.run(["crontab", "-"], input="\n".join(lines) + "\n", text=True, check=True, timeout=5)
    print(f"Upgraded existing myq schedule to one minute on {host}; backup: {backup}")


if __name__ == "__main__":
    main()
