#!/usr/bin/env bash
# Run once from an approved scheduler; argument is a private data-repo checkout.
set -euo pipefail
export PATH="/opt/slurm/bin:/usr/bin:/bin:$PATH"
checkout=$(realpath "${1:?Usage: publish_snapshot.sh /path/to/private-data-checkout}")
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
test -d "$checkout/.git" || { echo "Expected a dedicated Git checkout" >&2; exit 2; }
# Stop overlapping invocations; only this file is committed.
exec 9>"$checkout/.git/myq-snapshot.lock"
flock -n 9 || exit 0
mkdir -p "$script_dir/.local"
python3 "$script_dir/collect_profile.py" --output "$checkout/snapshot.json" \
  --database "$script_dir/.local/history.sqlite3" --history "$checkout/history" \
  --retention-days "${MYQ_RETENTION_DAYS:-30}"
git -C "$checkout" add -A -- snapshot.json history/
git -C "$checkout" diff --cached --quiet -- snapshot.json history/ && exit 0
git -C "$checkout" commit --only -m "Update myq queue and Profile history" -- snapshot.json history/
GIT_TERMINAL_PROMPT=0 git -C "$checkout" push origin HEAD
python3 "$script_dir/migrate_schedule.py"
