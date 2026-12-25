"""Exercise the exact portable SQL used in the generated notebook, without Azure."""
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "automation"))
import build
from nem_revisions import NEM_SELECTION


class NemRevisions(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE nem_candidates(region, settlement_time_utc, period_type,
                total_demand_mw, rrp_aud_per_mwh, source_file, ingested_at);
            CREATE TABLE nem_landing_times(source_file PRIMARY KEY, landed_at);
        """)

    def add(self, path, time, rows, ingested=100):
        self.db.execute("INSERT INTO nem_landing_times VALUES (?,?)", (path, time))
        self.db.executemany("INSERT INTO nem_candidates VALUES (?,?,'TRADE',?,?,?,?)",
                            [(*row, path, ingested) for row in rows])

    def selected(self):
        return {(r['region'], r['settlement_time_utc']):
                (r['total_demand_mw'], r['rrp_aud_per_mwh'], r['conflict'])
                for r in self.db.execute(NEM_SELECTION)}

    def test_overlap_correction_extension_and_sparse_history(self):
        self.add('a', 1, [('SA1', 1, 4, 5), ('SA1', 2, 6, 7), ('SA1', 3, 1, 9)])
        self.add('b', 2, [('SA1', 2, 6, 7), ('SA1', 3, 2, -5), ('SA1', 4, 4, 0)])
        expected = {('SA1', 1): (4, 5, 0), ('SA1', 2): (6, 7, 0),
                    ('SA1', 3): (2, -5, 0), ('SA1', 4): (4, 0, 0)}
        self.assertEqual(self.selected(), expected)
        self.assertEqual(self.selected(), expected)

    def test_late_discovery_and_region_isolation(self):
        self.add('new', 3, [('NSW1', 1, 3, 4)], ingested=10)
        self.add('old', 1, [('NSW1', 1, 2, 1), ('VIC1', 1, 1, 2)], ingested=20)
        self.assertEqual(self.selected(), {('NSW1', 1): (3, 4, 0), ('VIC1', 1): (1, 2, 0)})

    def test_equal_values_at_same_time(self):
        for path in ['b', 'a']:
            self.add(path, 1, [('VIC1', 2, -3, -4)])
        rows = self.db.execute(NEM_SELECTION).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]['source_file'], rows[0]['conflict']), ('a', 0))

    def test_ambiguous_latest_price_or_demand(self):
        self.add('a', 1, [('SA1', 1, 2, 4), ('SA1', 2, 3, 4)])
        self.add('b', 1, [('SA1', 1, 2, 5), ('SA1', 2, 4, 4)])
        self.assertEqual([r['conflict'] for r in self.db.execute(NEM_SELECTION)], [1, 1])

    def test_built_silver_selects_before_merge(self):
        with tempfile.TemporaryDirectory() as folder:
            build.build(Path(folder))
            code = (Path(folder) / 'silver.py').read_text()
            nem = code.split('NEM Silver MERGE completed')[0]
            self.assertIn(NEM_SELECTION, nem)
            self.assertLess(nem.index('df_nem_silver = resolve_nem'), nem.index('.merge('))
            self.assertNotIn('source.ingested_at > target.ingested_at', nem)
            self.assertIn('target.total_demand_mw <=> source.total_demand_mw', nem)
            self.assertIn('chosen.where("conflict = 1")', nem)
