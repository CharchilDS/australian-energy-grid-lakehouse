import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "automation"))
import run_daily as runner
from refresh_policy import policy, verify


class RefreshPolicy(unittest.TestCase):
    first = datetime(2027, 1, 3, 6, tzinfo=timezone.utc)

    def test_only_two_dates_even_in_later_years(self):
        days = [self.first + timedelta(days=i) for i in range(-10, 1500)]
        allowed = [policy("schedule", "1", "", d) for d in days]
        self.assertEqual([a for a in allowed if a[0] != "skip"],
                         [("apply", "2027-01-03"), ("apply", "2027-01-10")])

    def test_time_and_attempt(self):
        for offset in (-1, 600):
            self.assertEqual(policy("schedule", "1", "", self.first + timedelta(minutes=offset))[0], "skip")
        self.assertEqual(policy("schedule", "1", "", self.first + timedelta(minutes=45))[0], "apply")
        self.assertEqual(policy("schedule", "2", "", self.first)[0], "skip")

    def test_recheck_before_login(self):
        env = dict(GITHUB_EVENT_NAME="schedule", GITHUB_RUN_ATTEMPT="1", SCHEDULE_SLOT="2027-01-03")
        verify(env, "apply", self.first)
        for delta in (1, 7, 12, 365):
            with self.assertRaises(ValueError):
                verify(env, "apply", self.first + timedelta(days=delta))
        with self.assertRaises(ValueError):
            verify(env, "preview", self.first)

    def test_manual_after_cutoff(self):
        for mode in ("preview", "apply"):
            self.assertEqual(policy("workflow_dispatch", "1", mode, self.first + timedelta(days=50)), (mode, ""))
        with self.assertRaises(ValueError):
            policy("workflow_dispatch", "2", "apply", self.first)
        with self.assertRaises(ValueError):
            policy("push", "1", "apply", self.first)

    @patch.object(runner, "BlobClient")
    def test_atomic_date_reservation(self, client):
        upload = client.return_value.__enter__.return_value.upload_blob
        self.assertTrue(runner.claim_slot(None, "2027-01-03", "100"))
        self.assertFalse(upload.call_args.kwargs["overwrite"])
        upload.side_effect = runner.ResourceExistsError("duplicate")
        self.assertFalse(runner.claim_slot(None, "2027-01-03", "200"))
        upload.side_effect = RuntimeError("storage unavailable")
        with self.assertRaises(RuntimeError):
            runner.claim_slot(None, "2027-01-10", "300")

    def test_workflow_order(self):
        workflow = (ROOT / ".github/workflows/refresh.yml").read_text()
        self.assertIn("cron: '0 6 3,10 1 *'", workflow)
        self.assertIn("needs: gate", workflow)
        self.assertLess(workflow.index("refresh_policy.py --verify"), workflow.index("azure/login@"))
        self.assertIn("default: preview", workflow)
