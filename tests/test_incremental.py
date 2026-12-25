import sys
import unittest
from datetime import date, datetime
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import incremental as inc


class IncrementalTests(unittest.TestCase):
    now = datetime.fromisoformat("2026-12-25T12:15:00+08:00")

    def test_baseline(self):
        nem, months, years, days = inc.plan_incremental(self.now, 7, date(2026, 12, 17))
        self.assertEqual(nem, days)
        self.assertEqual(days, [date(2026, 12, i) for i in range(18, 25)])
        self.assertEqual((months, years), ([(2026, 12)], [2026]))

    def test_noon_boundary_utc(self):
        for time, last in [('03:59', 23), ('04:00', 24)]:
            moment = datetime.fromisoformat(f'2026-12-25T{time}:00+00:00')
            self.assertEqual(inc.plan_incremental(moment, 1)[3], [date(2026, 12, last)])

    def test_catchup_across_year_and_month(self):
        moment = datetime.fromisoformat("2027-01-12T13:00:00+08:00")
        nem, months, years, days = inc.plan_incremental(moment, 7, date(2026, 12, 17))
        self.assertEqual(len(days), 25)
        self.assertEqual(nem, days)
        self.assertEqual(months, [(2026, 12), (2027, 1)])
        self.assertEqual(years, [2026, 2027])

    def test_revision_window_preserved(self):
        self.assertEqual(len(inc.plan_incremental(self.now, 7, date(2026, 12, 24))[3]), 7)

    def test_invalid_windows(self):
        with self.assertRaises(ValueError):
            inc.plan_incremental(self.now, 7, date(2026, 12, 25))
        with self.assertRaises(ValueError):
            inc.plan_incremental(datetime(2026, 12, 25), 7)
        with self.assertRaises(ValueError):
            inc.plan_incremental(self.now, 0)

    @patch.object(inc, 'AzureCliCredential')
    @patch.object(inc, 'land_day')
    @patch.object(inc, 'land_annual_csv')
    @patch.object(inc, 'land_month')
    def test_preview_and_missing_source(self, month, annual, day, auth):
        inc.run_incremental(self.now, 7, dry_run=True)
        for mock in (month, annual, day, auth):
            mock.assert_not_called()
        missing = HTTPError('local', 404, 'missing', {}, None)
        self.addCleanup(missing.close)
        day.side_effect = [missing, None]
        with self.assertRaisesRegex(SystemExit, '2026-12-23'):
            inc.run_incremental(self.now, 2)
        self.assertEqual((month.call_count, annual.call_count, day.call_count), (4, 2, 2))
        for mock in (month, annual, day):
            self.assertIs(mock.call_args.args[-1], auth.return_value.__enter__.return_value)
