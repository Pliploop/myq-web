# myq in the browser

Interface: https://pliploop.github.io/myq-web/

Private snapshot repository: https://github.com/Pliploop/myq-data

A static GitHub Pages dashboard and a one-shot Slurm snapshot exporter. No cluster web server or personal daemon. No dependencies beyond Python 3, Git, Slurm tools, and a scheduler.

## Try locally

Open dist/index.html in a browser and click Explore demo. No server is required.
To view real data, run on the cluster:

    python3 snapshot.py --output .local/snapshot.json

Copy that JSON to your laptop and choose Open snapshot. Actual snapshots are private working data and are excluded from Git by .gitignore.

Light mode is the default. The Dark / Light control remembers only your theme preference in browser storage. The interface uses flat surfaces, square controls, and thin rules.

The dashboard supports searching, state filters, job details, stdout/stderr selection, copying logs, and snapshot age/staleness. CPU/GPU counts are allocations. GPU peak activity and GPU memory are Slurm task high-water marks from one batched sstat query per snapshot, not instantaneous utilization. Missing accounting is displayed as unavailable, never as zero. A snapshot cannot deliver live log streaming.

## Scheduled operation

Use two repositories:
1. An interface repository containing this project; publish only dist/ to GitHub Pages.
2. A dedicated PRIVATE data repository containing snapshot.json.

Open the interface and choose Connect. The data repository is prefilled. Use the Create a read-only token link, select Only select repositories → myq-data, retain Contents: read, generate the token and paste it into the connection form. Do not send the token through chat.

The browser reads the private data repository using a fine-grained GitHub token with Contents: read. It keeps that token only in page memory and sends it only to api.github.com. Reloading disconnects. No SSH credentials enter the browser. Do not put real snapshots in dist/ or publish them via a public Pages artifact.

A separate write credential scoped to the data repository is needed by whichever machine publishes snapshots. Configure that credential using Git's usual SSH or credential-helper support; never commit it.

### Short scheduled task on an approved login node

This avoids inbound automated SSH authentication entirely. System cron starts an exporter periodically; it captures data, pushes one file, and exits. There is no sleeping loop or user process between snapshots.

The prepared data checkout is /data/home/acw749/myq-data. From an Apocrita login node, install the schedule with:

    bash /data/home/acw749/myq-web/install_schedule.sh

The installer refuses compute nodes, tests a complete snapshot publication before installing cron, preserves a backup of the existing crontab, and replaces only its own marked entry. To remove it later, run install_schedule.sh --remove on the same host.

To run one publication manually:

    bash /data/home/acw749/myq-web/publish_snapshot.sh /absolute/path/to/private-data-checkout

Example crontab (not installed by this project):

    PATH=/opt/slurm/bin:/data/home/acw749/miniconda3/bin:/usr/bin:/bin
    * * * * * /usr/bin/bash /data/home/acw749/myq-web/publish_snapshot.sh /absolute/path/to/private-data-checkout >> /data/home/acw749/myq-web/.local/publish.log 2>&1

Create .local/ first. Install cron only on the approved stable login host, not inside a temporary compute allocation. The script locks against overlaps and only commits snapshot.json. Each invocation is finite. The exporter keeps the last good snapshot when Slurm fails, and the page labels old data stale.

If cluster policy excludes scheduled user tasks, the alternative is a GitHub Actions schedule that SSHes in, runs snapshot.py once, and saves the result to the private data repository. GitHub schedules run at most every five minutes and may be delayed. Apocrita normally requires both an SSH key and account password; confirm a supported unattended authentication method before using this route. This project does not provision SSH credentials or an unattended login bypass.

## Publish the interface

Push the interface source to a GitHub repository and set Pages source to GitHub Actions. Run the included Publish dashboard interface workflow manually. It uploads only dist/, excluding actual snapshots and publisher state.

The website periodically checks GitHub for a newer snapshot while visible. This polling never contacts the cluster; only the scheduled exporter does. Data remains private even if the interface repository is public.

## Collection limits

- The legacy snapshot command uses one squeue query and at most one sstat query; up to six running-job log lookups. The Profile publisher adds bounded metadata, accounting, rank and device sampling queries. GPU peak accounting covers up to 50 running GPU jobs.
- GPU task high-water marks can exceed 100% for a task using multiple GPUs; values are preserved and labeled as peaks. Memory is converted from Slurm bytes to GiB in the interface.
- Each stdout/stderr tail reads at most 32 KiB; output retains 80 lines, each clipped to 500 characters.
- Recently departed jobs retain log tails for up to one day, capped at 20 jobs. LEFT_QUEUE is not a claim of success; final accounting state is not queried.
- Files are read without modifying jobs or logs. No cancellation, reprioritization, or job-script edits. Profile GPU sampling adds brief overlapping monitoring steps to existing allocations.
- The scheduler is installed separately by install_schedule.sh on the chosen login host.

Sources:
- https://docs.github.com/en/pages/getting-started-with-github-pages/using-custom-workflows-with-github-pages
- https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule
- https://docs.hpc.qmul.ac.uk/intro/login/

## Profile

Profile is a second view; Queue, log inspection, the terminal myq command, themes,
and the existing private repository connection continue to work as before.

- Shared 1h / 6h / 24h / 7d / 30d / custom time windows, partition and job filters.
- Resource histories: sampled GPU activity and memory, CPU efficiency, task RSS,
  Slurm GPU task peaks, GPU power and temperature, allocated GPUs and CPU cores.
- Running, waiting and held task counts; compressed array elements are counted.
- Fair-share by account association, weighted contributions, job score and
  partition priority rank histories. Ties and current blockers are explicit.
  Priority order includes blocked pending tasks and is not a start prediction.
- Final accounting outcomes, allocated GPU-hours, and queue-wait history.
- Hover/touch or keyboard arrows to inspect charts, CSV export of the selected
  resource series, a compact waiting table with an option to show all jobs.

### Collection and retention

`publish_snapshot.sh` uses `collect_profile.py` once per minute. Priority factors,
fair-share and final accounting are queried every five minutes. Accounting uses
an overlapping incremental lookback, with an initial retention-window query, so
short jobs and late final states can be recovered. The latest snapshot stays
schema version 1 with additive Profile fields and an expected 60-second cadence.
A finite publisher lock prevents overlapping invocations.

GPU activity is collected by brief `srun --jobid=... --overlap --exact` steps
named `myq-profile` inside existing running allocations. No new allocation or
training-script changes are required. Each step runs `nvidia-smi` once on each
allocated node and exits. Device UUIDs are deduplicated and the expected GPU count
must match; partial device readings are unavailable, not zero. At most four steps
run concurrently, with a budget of 16 GPU jobs per collection. This adds small
monitoring steps to Slurm accounting; it does not interrupt the training process.
Set `MYQ_GPU_SAMPLER=off` in the publisher environment to disable these steps.

The private collector database is `.local/history.sqlite3` (SQLite, mode 0600).
It retains raw observations for 30 days by default. Pending readings are stored
on changes plus 15-minute heartbeats. History contains metrics and job metadata,
not stdout/stderr tails. CPU efficiency requires two valid counter observations;
RSS is step accounting and may be partial. GPU device samples are snapshots of
activity, not an average over the entire preceding minute.

The private data repository receives:

- `snapshot.json`: current queue, logs, current resource metrics and priority.
- `history/index.json`: available times, job catalog and retention settings.
- `history/raw/`: hourly minute observations for the latest 48 hours.
- `history/daily/`: 15-minute summaries for the full retention window.
- `history/jobs/`: lazy-loaded per-job resource and priority observations.
- `history/outcomes.json`: final accounting outcomes.

The browser loads history only when Profile opens. Recent 1h/6h windows use
minute observations; longer views use summaries. Selecting a job loads its
individual observations. Gaps and unavailable metrics are retained. All access
uses the same in-memory, read-only token sent only to api.github.com.
Only `dist/` is published publicly; actual history and logs stay private.

Retention is configurable with `MYQ_RETENTION_DAYS=7`, `14`, `30`, `60`, or `90`
in the publishing environment, or `--retention-days` on the collector/history CLI.
Cleanup removes expired database and current exported observations. Older Git
commits remain historical copies; rolling retention is not a Git-history erasure
policy. UI time selection does not change the collector retention setting.

To backfill recorded snapshots (existing peaks and scores are not live activity):

    python3 history.py --database .local/history.sqlite3 \
      --destination /data/home/acw749/myq-data/history \
      --backfill /data/home/acw749/myq-data --retention-days 30

Historical snapshots can recover job counts, allocations, recorded priorities and
GPU peaks. Fair-share, queue rank and sampled GPU activity start when their new
collector is enabled. Failed/cancelled jobs are not inferred from queue departure.

### Existing cron migration

On its next successful run on an existing login host, the updated publisher calls
`migrate_schedule.py`. It changes only an existing entry marked
`# myq-snapshot-publisher` to `* * * * *`, saves a private backup, and preserves
unrelated entries. It never installs cron on a compute node. This supports an
existing login-host schedule when interactive SSH is required to log in.

### Verification

    python3 -m unittest -v test_snapshot.py test_profile.py
    node check_ui.cjs
    node --check dist/profile.js
    bash -n publish_snapshot.sh install_schedule.sh

The GitHub Pages workflow runs these checks and deploys changes to `dist/` on
push to main; manual workflow dispatch remains available.
