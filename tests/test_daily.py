import json
import os
import subprocess
from unittest.mock import patch
import sys
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "automation"))
from build import ROOT, SEP, START, END, build
from build_daily import build_daily, validate_daily
import run
from coverage_date import coverage_date
from backfill_missing import slots


class DailyBundle(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name) / "daily"
        build_daily(self.out)

    def read(self, name):
        return (self.out / name).read_text(encoding="utf-8")

    @patch("subprocess.run")
    def test_isolated_validation(self, invoke):
        invoke.return_value.returncode = 0
        with patch.object(run, "WORK", self.out.parent), patch.object(
            run, "workspace", return_value="https://test.invalid"
        ), patch.dict(os.environ, DATABRICKS_CONFIG_PROFILE="other"):
            validate_daily(self.out)
            self.assertEqual(os.environ["DATABRICKS_CONFIG_PROFILE"], "other")
        self.assertEqual([c.args[0] for c in invoke.call_args_list], [
            ["databricks", "current-user", "me"],
            ["databricks", "bundle", "validate", "--strict", "-t", "daily"],
        ])
        for call in invoke.call_args_list:
            env = call.kwargs["env"]
            self.assertNotIn("DATABRICKS_CONFIG_PROFILE", env)
            self.assertEqual(env["DATABRICKS_AUTH_TYPE"], "azure-cli")
            self.assertEqual(env["DATABRICKS_HOST"], "https://test.invalid")
            self.assertEqual(Path(env["DATABRICKS_CONFIG_FILE"]).read_bytes(), b"")
            self.assertEqual(call.kwargs["cwd"], self.out)

    @patch("run.workspace_env", return_value={})
    @patch("subprocess.run")
    def test_validation_stops_at_failed_step(self, invoke, _):
        for codes, label in [([1], "Workspace authentication"), ([0, 1], "Strict daily validation")]:
            invoke.reset_mock()
            invoke.side_effect = [subprocess.CompletedProcess([], code) for code in codes]
            with self.assertRaisesRegex(SystemExit, label):
                validate_daily(self.out)
            self.assertEqual(invoke.call_count, len(codes))

    def test_graph_and_isolation(self):
        config = json.loads(self.read("databricks.yml"))
        job = config["resources"]["jobs"]["daily_refresh"]
        self.assertEqual(job["max_concurrent_runs"], 1)
        self.assertNotIn("schedule", job)
        self.assertEqual(job["parameters"], [{"name":"through_date", "default":""}])
        self.assertEqual([t["task_key"] for t in job["tasks"]],
                         ["bronze", "silver", "reconcile", "gold"])
        previous = []
        for task in job["tasks"]:
            self.assertEqual(task.get("depends_on", []), previous)
            self.assertEqual(task["run_if"], "ALL_SUCCESS")
            self.assertTrue((self.out / task["notebook_task"]["notebook_path"]).is_file())
            previous = [{"task_key":task["task_key"]}]

    def test_dynamic_manifest(self):
        parts = self.read("bronze.py").split(SEP)
        for end, count in [(END,1232), (date(2026,12,24),1239), (date(2027,1,1),1253)]:
            scope = {"start": START, "end": end}
            exec(parts[-2], scope)
            exec(parts[-1].splitlines()[0], scope)
            self.assertEqual(len(scope["manifest"]), count)
            self.assertEqual(scope["manifest"], [s[0] for s in slots(START,end)])

    def test_date_limits(self):
        before = datetime.fromisoformat("2026-12-25T03:59:00+00:00")
        noon = datetime.fromisoformat("2026-12-25T04:00:00+00:00")
        for value in ["", "20261224", "2023-12-31", "2026-12-24", "2026-12-25"]:
            with self.assertRaises(ValueError):
                coverage_date(value, START, before)
        self.assertEqual(coverage_date("2026-12-24", START, noon), date(2026,12,24))

    def test_coverage_before_gold(self):
        for name in ["bronze","silver","reconcile"]:
            code = self.read(name+".py")
            self.assertIn('dbutils.widgets.get("through_date")', code.split(SEP)[0])
            self.assertNotIn(str(END), code)
        checks = self.read("reconcile.py")
        self.assertIn("0 < price_slots <= 288", checks)
        self.assertIn("missing_scada", checks)
        self.assertEqual(checks.count("dbutils.notebook.exit"), 1)
        self.assertIn("check_daily_view()", self.read("gold.py"))

    def test_daily_gold_uses_only_bounded_sources(self):
        gold = self.read("gold.py")
        setup, queries = gold.split("date_bounds = spark.sql")
        self.assertIn('dbutils.widgets.get("through_date")', setup)
        self.assertEqual(setup.count('F.col("dispatch_interval_utc") < F.lit(exclusive)'), 3)
        self.assertEqual(setup.count('F.col("interval_date") <= F.lit(end)'), 1)
        self.assertNotIn("energy_prod.silver.", queries)
        for table in ("nem_price_demand", "wem_market_clearing_prices",
                      "wem_operational_demand", "wem_facility_scada_readings"):
            self.assertIn(f'createOrReplaceTempView("verified_{table}")', setup)
            self.assertIn(f'FROM verified_{table}', queries)
            self.assertIn(f'"verified_{table}"', queries)

    def test_historical_unchanged(self):
        historical = self.out.parent/"historical"
        build(historical)
        self.assertEqual((historical/"databricks.yml").read_bytes(), (ROOT/"databricks.yml").read_bytes())
        orig = (historical/"bronze.py").read_text(encoding="utf-8")
        self.assertIn(str(END), orig)
        self.assertNotIn("through_date", orig)
        self.assertEqual(orig.split(SEP)[1:-1], self.read("bronze.py").split(SEP)[1:-2])
        with self.assertRaises(ValueError):
            build_daily(ROOT / ".backfill-run/bundle")
