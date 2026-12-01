import json
from datetime import datetime, timezone, timedelta
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import history
import telemetry


def snapshot(t, state="RUNNING", priority=5, cpu=None):
    job = {"id":"123", "name":"experiment", "partition":"gpu", "account":"research",
           "state":state, "priority":priority, "cpus":8, "nodes":1, "gres":"gres/gpu:2", "reason":"Priority",
           "logs":{"StdOut":{"text":"PRIVATE LOG MUST NOT ENTER HISTORY"}},
           "resources":{"gpu_util_percent":80, "cpu_seconds":cpu, "sampled_at":t.isoformat()},
           "gpu_usage":{"util_peak_percent":100,"memory_peak_bytes":4096}}
    return {"schema_version":1,"user":"user","generated_at":t.isoformat(),"jobs":[job],
            "profile":{"associations":[{"account":"research","fairshare":.2}],"outcomes":[]}}


class ProfileTests(unittest.TestCase):
    def test_history_excludes_logs_and_preserves_peak_separation(self):
        with tempfile.TemporaryDirectory() as root:
            db=history.open_db(Path(root)/"history.sqlite")
            s=snapshot(datetime.now(timezone.utc)); history.record(db,s)
            history.export(db,Path(root)/"history",full=True)
            job=json.loads((Path(root)/"history/jobs/123.json").read_text())
            point=dict(zip(job["fields"],job["points"][0]))
            self.assertEqual(point["gpu_percent"],80)
            self.assertEqual(point["gpu_peak_percent"],100)
            for file in (Path(root)/"history").rglob("*.json"):
                self.assertNotIn("PRIVATE LOG",file.read_text())
            db.close()

    def test_retention_removes_old_samples_points_and_job_files(self):
        with tempfile.TemporaryDirectory() as root:
            db=history.open_db(Path(root)/"history.sqlite")
            now=datetime.now(timezone.utc)
            old=snapshot(now-timedelta(days=35));old["jobs"][0]["id"]="111"
            history.record(db,old);history.record(db,snapshot(now));db.commit()
            stale=Path(root)/"history/jobs/111.json";stale.parent.mkdir(parents=True);stale.write_text("old")
            history.export(db,Path(root)/"history",30,full=True)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM samples").fetchone()[0],1)
            self.assertFalse(stale.exists())
            db.close()

    def test_pending_points_are_sparse_and_have_no_allocated_gpu_time(self):
        with tempfile.TemporaryDirectory() as root:
            db=history.open_db(Path(root)/"db")
            now=datetime.now(timezone.utc)
            for i in range(3):history.record(db,snapshot(now+timedelta(minutes=i),"PENDING"))
            self.assertEqual(db.execute("SELECT COUNT(*) FROM points").fetchone()[0],1)
            point=json.loads(db.execute("SELECT payload FROM points").fetchone()[0])
            self.assertEqual(point[history.JOB_FIELDS.index("gpus")],0)
            self.assertEqual(point[history.JOB_FIELDS.index("cpus")],0)
            db.close()

    def test_array_tasks_and_holds_are_counted_separately(self):
        self.assertEqual(telemetry.array_count("123_[0-8:2,12%2]"),6)
        s=snapshot(datetime.now(timezone.utc),"PENDING",0)
        s["jobs"][0]["id"]="123_[0-7%2]"
        total=history.summarize(s["jobs"])
        self.assertEqual(total["held"],8)
        self.assertEqual(total["waiting"],0)
        self.assertIsNone(total["gpu_percent"])

    def test_cpu_interval_and_counter_reset(self):
        now=datetime.now(timezone.utc)
        before=snapshot(now-timedelta(minutes=1),cpu=100)
        current=snapshot(now)
        output="123.0|2|cpu=00:05:40|100K|200K\n123.extern|1|cpu=999999999999-00:00:00||\n"
        with patch.object(telemetry,"run",return_value=output):
            telemetry.live_accounting(current["jobs"],before,now.isoformat(),[])
        self.assertEqual(current["jobs"][0]["resources"]["cpu_percent"],50)
        output="123.0|2|cpu=00:00:01|100K|200K\n"
        with patch.object(telemetry,"run",return_value=output):
            telemetry.live_accounting(current["jobs"],before,now.isoformat(),[])
        self.assertNotIn("cpu_percent",current["jobs"][0]["resources"])

    def test_gpu_sampler_uses_allocation_and_rejects_partial_device_data(self):
        jobs=snapshot(datetime.now(timezone.utc))["jobs"]
        rows="0, GPU-a, 80, 100, 200, 120, 55\n1, GPU-b, 100, 200, 200, 130, 60\n"
        with patch.object(telemetry.subprocess,"check_output",return_value=rows) as call:
            telemetry.gpu_samples(jobs,[])
        self.assertIn("--overlap",call.call_args.args[0])
        self.assertIn("--jobid=123",call.call_args.args[0])
        self.assertEqual(jobs[0]["resources"]["gpu_util_percent"],90)
        self.assertEqual(jobs[0]["resources"]["gpu_memory_bytes"],300*1024**2)
        self.assertEqual(jobs[0]["resources"]["gpu_temperature_c"],60)
        jobs=snapshot(datetime.now(timezone.utc))["jobs"]
        jobs[0]["resources"]={}
        with patch.object(telemetry.subprocess,"check_output",return_value=rows.splitlines()[0]):
            telemetry.gpu_samples(jobs,[])
        self.assertNotIn("gpu_util_percent",jobs[0]["resources"])

    def test_rank_counts_ties_and_array_elements(self):
        jobs=snapshot(datetime.now(timezone.utc),"PENDING")["jobs"]
        with patch.object(telemetry,"run",return_value="123|gpu|5|Priority\n200_[0-3]|gpu|6|Priority\n201|gpu|5|Dependency\n"):
            telemetry.queue_ranks(jobs,[])
        self.assertEqual(jobs[0]["queue_priority"]["higher"],4)
        self.assertEqual(jobs[0]["queue_priority"]["tied"],1)

    def test_account_and_priority_formats(self):
        jobs=snapshot(datetime.now(timezone.utc),"PENDING")["jobs"]
        jobs[0]["user"]="user"
        with patch.object(telemetry,"run",return_value="123|gpu|research|1999|2000|1|0|0|0|0|0\n") as call:
            telemetry.priority(jobs,[])
        self.assertIn("%o",call.call_args.args[0][-1])
        self.assertEqual(jobs[0]["account"],"research")
        self.assertEqual(jobs[0]["priority_factors"]["nice"],1)

    def test_rollup_excludes_collection_gaps_from_coverage(self):
        total=history.summarize(snapshot(datetime.now(timezone.utc))["jobs"])
        samples=[{"t":t,"totals":total,"partitions":{"gpu":total},"expected_interval_seconds":60} for t in (0,60,180)]
        result=history.rollup(samples)
        self.assertEqual(result[0]["totals"]["coverage_seconds"],60)


if __name__=="__main__":unittest.main()
