"""Best-effort, read-only Slurm profiling. Missing observations stay missing."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import csv
import io
import math
import os
import re
import subprocess


def run(args, timeout=12):
    return subprocess.check_output(args, text=True, stderr=subprocess.PIPE, timeout=timeout,
                                   env=dict(os.environ, TZ="UTC"))


def number(value):
    try:
        result = float(value)
        return result if math.isfinite(result) and result >= 0 else None
    except (ValueError, TypeError):
        return None


def seconds(value):
    try:
        days, clock = value.split("-", 1) if "-" in value else ("0", value)
        fields = [float(v) for v in clock.split(":")]
        result = int(days) * 86400 + sum(v * 60 ** i for i, v in enumerate(reversed(fields)))
        return result if math.isfinite(result) and 0 <= result < 1e11 else None
    except (ValueError, TypeError):
        return None


def memory(value):
    match = re.fullmatch(r"([\d.]+)([KMGTPE]?)(?:i?B)?", value or "", re.I)
    if not match:
        return None
    value = number(match[1])
    return value * 1024 ** (" KMGTPE".index(match[2].upper())) if value is not None else None


def fields(row):
    return dict(re.findall(r"(?:^|\s)([A-Za-z][A-Za-z0-9_]*)=(\S*)", row))


def array_count(job_id):
    match = re.search(r"_\[([^]]+)\]", job_id)
    if not match:
        return 1
    total = 0
    for item in match[1].split("%", 1)[0].split(","):
        part = re.fullmatch(r"(\d+)(?:-(\d+)(?::(\d+))?)?", item)
        if not part:
            return 1
        start, end, step = int(part[1]), int(part[2] or part[1]), int(part[3] or 1)
        total += max(0, (end - start) // max(1, step) + 1)
    return total


def gpu_count(job):
    return sum(int(n) for n in re.findall(r"gpu(?::[^,():]+)*:(\d+)", job.get("gres", ""))) * job.get("nodes", 1)


def held(job):
    return job.get("priority") == 0 or "held" in job.get("reason", "").lower()


def live_accounting(jobs, previous, sampled_at, errors):
    candidates = [j for j in jobs if j["state"] == "RUNNING"][:200]
    for job in candidates:
        job["resources"] = {"sampled_at": sampled_at}
    if not candidates:
        return
    try:
        output = run(["sstat", "--allsteps", "--noheader", "--parsable2", "--noconvert",
                      "--jobs=" + ",".join(j["id"] for j in candidates),
                      "--format=JobID,NTasks,TRESUsageInTot,AveRSS,MaxRSS"])
    except (subprocess.SubprocessError, OSError):
        errors.append("Live CPU/RAM accounting unavailable")
        return
    totals = {}
    for row in output.splitlines():
        parts = row.split("|")
        if len(parts) < 5:
            continue
        job_id, _, suffix = parts[0].partition(".")
        if suffix == "extern":
            continue
        values = dict(p.split("=", 1) for p in parts[2].split(",") if "=" in p)
        cpu, rss, peak = seconds(values.get("cpu", "")), memory(parts[3]), memory(parts[4])
        tasks = number(parts[1]) or 1
        total = totals.setdefault(job_id, {})
        if cpu is not None:
            total["cpu_seconds"] = total.get("cpu_seconds", 0) + cpu
        if rss is not None:
            total["rss_bytes"] = total.get("rss_bytes", 0) + rss * tasks
        if peak is not None:
            total["rss_peak_task_bytes"] = max(total.get("rss_peak_task_bytes", 0), peak)
    old = {j["id"]: j for j in (previous or {}).get("jobs", [])}
    for job in candidates:
        usage = job["resources"]
        usage.update(totals.get(job["id"], {}))
        before = old.get(job["id"], {}).get("resources", {})
        try:
            dt = (datetime.fromisoformat(sampled_at) - datetime.fromisoformat(before["sampled_at"])).total_seconds()
            delta = usage["cpu_seconds"] - before["cpu_seconds"]
            cores = job["cpus"]
            if 0 < dt <= 900 and cores > 0 and 0 <= delta <= dt * cores * 1.1:
                usage["cpu_percent"] = round(100 * delta / dt / cores, 2)
                usage["cpu_interval_seconds"] = round(dt)
        except (KeyError, TypeError, ValueError):
            pass


def job_metadata(jobs, user, errors):
    try:
        output = run(["squeue", "--noheader", "--user=" + user, "--format=%i|%a|%V|%S|%e"])
        by_id = {j["id"]: j for j in jobs}
        for row in output.splitlines():
            cells = row.split("|")
            if len(cells) == 5 and cells[0] in by_id:
                by_id[cells[0]].update(dict(zip(["account", "submit", "start", "estimated_end"], cells[1:])))
    except (subprocess.SubprocessError, OSError):
        errors.append("Job submission/start metadata unavailable")


def priority(jobs, errors):
    try:
        # Explicit delimiters avoid column truncation of account names.
        output = run(["sprio", "--noheader", "--user=" + jobs[0]["user"],
                      "--format=%i|%r|%o|%Y|%F|%N|%A|%J|%P|%Q|%S"])
        by_id = {j["id"]: j for j in jobs}
        for row in output.splitlines():
            cells = [c.strip() for c in row.split("|")]
            if len(cells) != 11 or cells[0] not in by_id:
                continue
            job = by_id[cells[0]]
            job["account"] = cells[2]
            job["priority_factors"] = dict(zip(
                ["score", "fairshare", "nice", "age", "job_size", "partition", "qos", "site"],
                [number(v) for v in cells[3:]]))
    except (subprocess.SubprocessError, OSError):
        errors.append("Priority breakdown unavailable")


def associations(user, errors):
    try:
        output = run(["sshare", "--noheader", "--parsable2", "--users=" + user,
                      "--format=Account,User,RawShares,NormShares,RawUsage,NormUsage,EffectvUsage,FairShare,LevelFS"])
        result = []
        for row in output.splitlines():
            parts = [p.strip() for p in row.split("|")]
            if len(parts) < 9 or parts[1] != user:
                continue
            result.append(dict(account=parts[0], fairshare=number(parts[7]),
                               raw_usage=number(parts[4]), effective_usage=number(parts[6]),
                               level_fs=number(parts[8])))
        return result
    except (subprocess.SubprocessError, OSError):
        errors.append("Fair-share accounting unavailable")
        return None


def queue_ranks(jobs, errors):
    partitions = sorted({j["partition"] for j in jobs if j["state"] == "PENDING"})
    if not partitions:
        return
    try:
        output = run(["squeue", "--noheader", "--states=PENDING", "--partition=" + ",".join(partitions),
                      "--format=%i|%P|%Q|%r"])
        queues = {}
        for row in output.splitlines():
            cells = row.split("|")
            if len(cells) != 4:
                continue
            queues.setdefault(cells[1], []).append((cells[0], number(cells[2]) or 0, array_count(cells[0])))
        for job in jobs:
            if job["state"] != "PENDING":
                continue
            queue = queues.get(job["partition"], [])
            score = job["priority"]
            job["queue_priority"] = {
                "higher": sum(n for _, p, n in queue if p > score),
                "tied": max(0, sum(n for _, p, n in queue if p == score) - array_count(job["id"])),
                "total": sum(n for _, _, n in queue),
                "basis": "Pending tasks in this partition, including blocked jobs; priority order, not start order"}
    except (subprocess.SubprocessError, OSError):
        errors.append("Partition priority ranks unavailable")


def gpu_samples(jobs, errors):
    """Finite overlapping read-only steps; no SSH, training edits, or new allocations."""
    candidates = [j for j in jobs if j["state"] == "RUNNING" and gpu_count(j)]
    mode = os.environ.get("MYQ_GPU_SAMPLER", "slurm")
    for job in candidates:
        job.setdefault("resources", {})["gpu_status"] = "Sampler disabled" if mode == "off" else "Sampling budget reached"
    if mode == "off":
        return
    def query(job):
        args = ["srun", "--jobid=" + job["id"], "--overlap", "--exact",
                "--nodes=" + str(job.get("nodes", 1)), "--ntasks=" + str(job.get("nodes", 1)),
                "--ntasks-per-node=1", "--cpus-per-task=1", "--time=00:00:10", "--immediate=2",
                "--job-name=myq-profile", "nvidia-smi",
                "--query-gpu=index,uuid,utilization.gpu,memory.used,memory.total,power.draw,temperature.gpu",
                "--format=csv,noheader,nounits"]
        env = {k: v for k, v in os.environ.items() if not k.startswith("SLURM_") or k == "SLURM_CONF"}
        env["TZ"] = "UTC"
        try:
            output = subprocess.check_output(args, env=env, text=True, stderr=subprocess.PIPE, timeout=15)
            devices = {}
            for cells in csv.reader(io.StringIO(output)):
                if len(cells) == 7 and cells[0].strip().isdigit() and cells[1].strip().startswith("GPU-"):
                    devices[cells[1].strip()] = [number(c.strip()) for c in cells[2:]]
            rows = list(devices.values())
            if len(rows) != gpu_count(job):
                return job, None, "Incomplete allocated-GPU sample"
            return job, rows, None
        except (subprocess.SubprocessError, OSError):
            return job, None, "GPU monitoring step unavailable"
    # Four concurrent finite steps, at most 16 jobs per invocation; queue collection continues on failure.
    with ThreadPoolExecutor(max_workers=4) as pool:
        for job, rows, error in pool.map(query, candidates[:16]):
            usage = job["resources"]
            if error:
                usage["gpu_status"] = error
                continue
            for index, name, mode in [(0, "gpu_util_percent", "mean"), (1, "gpu_memory_bytes", "bytes"),
                                      (2, "gpu_capacity_bytes", "bytes"), (3, "gpu_power_watts", "sum"),
                                      (4, "gpu_temperature_c", "max")]:
                values = [row[index] for row in rows if row[index] is not None]
                if len(values) == len(rows):
                    usage[name] = round(max(values) if mode == "max" else sum(values) / len(values) if mode == "mean"
                                        else sum(values) * (1024 ** 2 if mode == "bytes" else 1), 2)
            usage["gpu_sampled_count"] = len(rows)
            usage["gpu_status"] = "Sampled allocated GPUs" if "gpu_util_percent" in usage else "GPU activity not reported"
    if candidates and not any(j.get("resources", {}).get("gpu_util_percent") is not None for j in candidates):
        errors.append("Sampled GPU activity unavailable; Slurm peaks remain available separately")


def completed(user, since, errors):
    try:
        output = run(["sacct", "--user=" + user, "--starttime=" + since, "--noheader", "--parsable2",
                      "--allocations", "--format=JobIDRaw,JobName%120,Partition,Account,State,ExitCode,Submit,Start,End,ElapsedRaw,AllocCPUS,AllocTRES%300,TotalCPU"], 18)
        result = []
        for row in output.splitlines():
            c = row.split("|")
            if len(c) < 13 or c[4].split()[0] not in ("COMPLETED", "FAILED", "CANCELLED", "TIMEOUT", "OUT_OF_MEMORY", "NODE_FAIL", "PREEMPTED", "BOOT_FAIL", "DEADLINE"):
                continue
            result.append(dict(id=c[0], name=c[1], partition=c[2], account=c[3], state=c[4].split()[0],
                               exit_code=c[5], submit=c[6], start=c[7], end=c[8], elapsed_seconds=number(c[9]),
                               cpus=number(c[10]), alloc_tres=c[11], cpu_seconds=seconds(c[12])))
        return result
    except (subprocess.SubprocessError, OSError):
        errors.append("Completed-job accounting unavailable")
        return None


def collect(snapshot, previous=None, slow=True, since=None):
    jobs = [j for j in snapshot["jobs"] if j["state"] != "LEFT_QUEUE"]
    errors = []
    for job in jobs:
        job["user"] = snapshot["user"]
    job_metadata(jobs, snapshot["user"], errors)
    live_accounting(jobs, previous, snapshot["generated_at"], errors)
    queue_ranks(jobs, errors)
    gpu_samples(jobs, errors)
    old_profile = (previous or {}).get("profile", {})
    if slow:
        if jobs:
            priority(jobs, errors)
        shares = associations(snapshot["user"], errors)
        outcomes = completed(snapshot["user"], since or "now-1day", errors)
        # scontrol config has spaces around '='; retain only meaningful numeric configuration.
        try:
            raw = run(["scontrol", "show", "config"])
            weights = {k: int(v) for k, v in re.findall(r"^(PriorityWeight\w+)\s*=\s*(\d+)\s*$", raw, re.M)}
            period = re.search(r"^PriorityCalcPeriod\s*=\s*(\S+)", raw, re.M)
        except (subprocess.SubprocessError, OSError):
            weights, period = {}, None
    else:
        shares, outcomes = old_profile.get("associations"), None
        weights, period = old_profile.get("weights", {}), None
        by_id = {j["id"]: j for j in (previous or {}).get("jobs", [])}
        for job in jobs:
            before = by_id.get(job["id"], {})
            for key in ("account", "priority_factors"):
                if key not in job and key in before:
                    job[key] = before[key]
    snapshot["profile"] = {"version": 1, "associations": shares, "weights": weights,
                           "priority_calculation_period": period[1] if period else old_profile.get("priority_calculation_period"),
                           "priority_sampled_at": snapshot["generated_at"] if slow else old_profile.get("priority_sampled_at"),
                           "accounting_sampled_at": snapshot["generated_at"] if outcomes is not None else old_profile.get("accounting_sampled_at"),
                           "errors": errors, "outcomes": outcomes}
    return snapshot
