import sys
import unittest
from pathlib import Path
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock, patch
from inspect import signature
from urllib.error import HTTPError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import backfill_missing as b


class BackfillTests(unittest.TestCase):
    def test_inventory(self):
        plan = list(b.slots(date(2024, 1, 1), date(2026, 12, 17)))
        self.assertEqual(len(plan), 1232)
        paths = []
        for names, upload, args in plan:
            signature(upload).bind(*args, credential=object())
            if upload == b.land_month and args[1:] in [(2024,11),(2026,12)]:
                paths.append(names[0])
            if upload == b.land_annual_csv and args[1] in (2024,2026):
                paths.append(names[0])
            if upload == b.land_day and (args[0] in (date(2024,11,1), date(2024,11,2))
                                         or args[0] >= date(2026,12,11)):
                paths.append(names[-1] if args[0] == date(2026,12,17) else names[0])
        container = Mock()
        container.list_blobs.side_effect = lambda name_starts_with: [
            SimpleNamespace(name=p, size=1) for p in paths if p.startswith(name_starts_with)]
        pending = b.missing(plan, container)
        self.assertEqual(len(pending), 1211)
        self.assertEqual(len(b.missing(list(b.slots(date(2025,1,1),date(2025,1,31))), container)),37)
        paths.extend(task[0][0] for task in pending)
        self.assertEqual(b.missing(plan,container), [])

    @patch.object(b, "sleep")
    def test_retry(self, sleep):
        upload = Mock(side_effect=[TimeoutError(), None])
        self.assertTrue(b.transfer((("a",), upload, ()), object()))
        self.assertEqual(upload.call_count, 2)
        upload.side_effect = HTTPError("url",404,"missing",{},None)
        self.addCleanup(upload.side_effect.close)
        self.assertFalse(b.transfer((("a",), upload, ()), object()))

    def test_dry_run(self):
        with patch.object(b,"ContainerClient") as client, patch.object(b,"transfer") as transfer:
            client.return_value.__enter__.return_value.list_blobs.return_value = []
            b.run(date(2025,1,1),date(2025,1,31),False)
            transfer.assert_not_called()


if __name__ == "__main__":
    unittest.main()
