import json
import sys
import unittest
from datetime import datetime, timedelta, date
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "automation"))
import run_daily as r


def publication(count, skip=None):
    start = datetime(2026, 12, 18, 8)
    rows = ["Dispatch Interval,Operational Demand"]
    for i in reversed(range(count)):
        if i != skip:
            rows.append(f"{start + timedelta(minutes=5*i):%d/%m/%Y %H:%M:%S},1200")
    return {2026: ("\n".join(rows) + "\n").encode("utf-8-sig")}


class Refresh(unittest.TestCase):
    def setUp(self):
        self.now = datetime.fromisoformat("2026-12-25T12:15:00+08:00")
        self.blob = Mock()
        missing = r.ResourceNotFoundError("missing")
        missing.error_code = "BlobNotFound"
        self.blob.download_blob.side_effect = missing
        self.db = self.enterContext(patch.object(r, "db", side_effect=self.command))
        self.land = self.enterContext(patch.object(r, "run_incremental"))
        self.land.return_value = publication(7 * 288)
        self.progress = dict.fromkeys(r.STEPS, "SUCCESS")
        self.silver = dict(through_date="2026-12-24", nem_price_demand=4,
                           wem_operational_demand=1, wem_facility_scada_readings=79)
        self.gold = dict(through_date="2026-12-24", fact_market_intervals={"rows": 5}, fact_facility_energy={"rows": 79},
                         duck_curve_days=5)
        self.active = False

    def command(self, tool, action, *args, **kwargs):
        if action == "list":
            return [{"job_id": 5}]
        if action == "list-runs":
            return [1] if self.active else []
        if action == "deploy":
            self.land.assert_called_once()
            return
        if action == "summary":
            return {"resources": {"jobs": {"daily_refresh": {"id": "5"}}}}
        if action == "get":
            return {"settings": {"name": r.JOB}}
        if action == "post":
            self.assertEqual(json.loads(args[-1]), dict(job_id=5, idempotency_token="energy-daily-42",
                             job_parameters={"through_date": self.silver["through_date"]}))
            return {"run_id": 9}
        if action == "get-run":
            return dict(state=dict(life_cycle_state="TERMINATED", result_state="SUCCESS"),
                        tasks=[dict(task_key=k, run_id=i, state=dict(result_state=v))
                               for i, (k, v) in enumerate(self.progress.items())])
        if action == "get-run-output":
            return {"notebook_output": {"result": json.dumps({"2": self.silver, "3": self.gold}[args[0]])}}
        self.fail(action)

    def run_live(self):
        r.refresh(self.blob, self.now, True, "42")

    def test_preview(self):
        r.refresh(self.blob, self.now, False, "42")
        self.land.assert_called_once_with(self.now, 7, r.END, dry_run=True)
        self.db.assert_not_called()
        self.blob.upload_blob.assert_not_called()

    def test_delayed_demand_publishes_only_complete_days(self):
        self.land.return_value = publication(7 * 288 - 621)
        self.silver["through_date"] = self.gold["through_date"] = "2026-12-21"
        self.run_live()
        saved = json.loads(self.blob.upload_blob.call_args.args[0])
        self.assertEqual(saved["requested_through"], "2026-12-24")
        self.assertEqual(saved["through_date"], "2026-12-21")

    def test_interior_gap_stops_before_deployment(self):
        self.land.return_value = publication(7 * 288, skip=80)
        with self.assertRaisesRegex(ValueError, "Interior demand gap"):
            self.run_live()
        self.assertFalse(any(c.args[1] in ("deploy", "post") for c in self.db.call_args_list))
        self.blob.upload_blob.assert_not_called()

    def test_no_regression_or_duplicate_intervals(self):
        days = r.plan_incremental(self.now, 7)[3]
        with self.assertRaisesRegex(ValueError, "regress"):
            r.demand_cutoff(publication(288), days, date(2026, 12, 19))
        sample = publication(288)
        sample[2026] += b"18/12/2026 08:00:00,1200\n"
        with self.assertRaisesRegex(ValueError, "duplicate"):
            r.demand_cutoff(sample, days, r.END)

    def test_mismatched_gold_date_blocks_watermark(self):
        self.gold["through_date"] = "2026-12-23"
        with self.assertRaisesRegex(ValueError, "reports disagree"):
            self.run_live()
        self.blob.upload_blob.assert_not_called()

    def test_first_success_creates_without_overwriting(self):
        self.run_live()
        self.land.assert_called_once_with(self.now, 7, r.END, dry_run=False)
        call = self.blob.upload_blob.call_args
        self.assertEqual(json.loads(call.args[0])["through_date"], "2026-12-24")
        self.assertFalse(call.kwargs.get("overwrite"))

    def test_conditional_advance(self):
        self.blob.download_blob.side_effect = None
        download = self.blob.download_blob.return_value
        download.readall.return_value = b'{"through_date":"2026-12-23"}'
        download.properties.etag = "original"
        self.run_live()
        self.assertEqual(self.blob.upload_blob.call_args.kwargs, dict(
            overwrite=True, etag="original", match_condition=r.MatchConditions.IfNotModified))

    def test_active_job_blocks_landing(self):
        self.active = True
        with self.assertRaisesRegex(RuntimeError, "Active run"):
            self.run_live()
        self.land.assert_not_called()

    def test_missing_source_blocks_deploy(self):
        self.land.side_effect = SystemExit("missing publication")
        with self.assertRaises(SystemExit):
            self.run_live()
        self.assertFalse(any(c.args[1] in ("deploy", "post") for c in self.db.call_args_list))
        self.blob.upload_blob.assert_not_called()

    def test_failed_gold_does_not_advance(self):
        self.progress["gold"] = "FAILED"
        with self.assertRaises(RuntimeError):
            self.run_live()
        self.blob.upload_blob.assert_not_called()

    def test_mismatched_reports_do_not_advance(self):
        self.gold["fact_market_intervals"]["rows"] = 4
        with self.assertRaises(ValueError):
            self.run_live()
        self.blob.upload_blob.assert_not_called()

    def test_unknown_storage_error_stops_run(self):
        self.blob.download_blob.side_effect = r.ResourceNotFoundError("missing container")
        with self.assertRaises(r.ResourceNotFoundError):
            self.run_live()
        self.land.assert_not_called()
