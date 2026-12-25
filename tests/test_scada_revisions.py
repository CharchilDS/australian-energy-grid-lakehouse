"""Offline checks for the SQL expressions in the generated SCADA merge."""
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "automation"))
import build
from scada_revisions import SCADA_SELECTION, SCADA_CHANGE, SCADA_INVALID, SCADA_KEY


class ScadaRevisions(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE scada_candidates(facility_code, dispatch_interval_utc,
                quantity_mwh, source_file, source_modified_at, content_sha256, reading_index);
            CREATE TABLE saved(facility_code, dispatch_interval_utc, quantity_mwh, source_modified_at);
        """)
        self.db.execute("CREATE VIEW winners AS " + SCADA_SELECTION)

    def add(self, name, time, qty, facility="A", interval=1):
        self.db.execute("INSERT INTO scada_candidates VALUES (?,?,?,?,?,?,0)",
                        (facility, interval, qty, name, time, "hash-" + name))

    def decisions(self):
        return list(self.db.execute(f"""
            SELECT CASE WHEN {SCADA_INVALID} THEN 'block'
                        WHEN target.facility_code IS NULL THEN 'insert'
                        WHEN {SCADA_CHANGE} THEN 'update' ELSE 'skip' END AS action
            FROM winners source FULL OUTER JOIN saved target ON {SCADA_KEY}
            ORDER BY source.facility_code, source.dispatch_interval_utc
        """))

    def actions(self):
        return [r["action"] for r in self.decisions()]

    def test_json_and_zip_same_measurement(self):
        self.add("trading.json", 1, -10)
        self.add("archive.zip", 2, -10)
        self.db.execute("INSERT INTO saved VALUES ('A',1,-10,1)")
        self.assertEqual(self.actions(), ["skip"])

    def test_correction_rerun_and_out_of_order_discovery(self):
        self.add("revision.zip", 2, -2)
        self.add("original.zip", 1, 5)
        self.db.execute("INSERT INTO saved VALUES ('A',1,5,1)")
        self.assertEqual(self.actions(), ["update"])
        self.db.execute("UPDATE saved SET source_modified_at=2, quantity_mwh=-2")
        self.assertEqual(self.actions(), ["skip"])

    def test_distinct_facilities_and_intervals_with_partial_revision(self):
        self.add("first.zip", 1, 12)
        self.add("first.zip", 1, 0, interval=2)
        self.add("first.zip", 1, -4, facility="B")
        self.add("second.zip", 2, 8)
        self.assertEqual(self.actions(), ["insert"] * 3)
        rows = self.db.execute("SELECT quantity_mwh FROM winners ORDER BY facility_code, dispatch_interval_utc")
        self.assertEqual([r[0] for r in rows], [8, 0, -4])

    def test_identical_tie_and_ambiguous_tie(self):
        self.add("a.zip", 1, 10)
        self.add("b.json", 1, 10)
        self.assertEqual(self.actions(), ["insert"])
        self.add("c.zip", 1, 11)
        self.assertEqual(self.actions(), ["block"])

    def test_duplicate_inside_one_file_blocks_even_with_newer_file(self):
        self.add("first.zip", 1, 10)
        self.add("first.zip", 1, 10)
        self.add("second.zip", 2, 11)
        self.assertEqual(self.actions(), ["block"])

    def test_missing_and_stale_inputs_cannot_roll_back_silver(self):
        self.db.execute("INSERT INTO saved VALUES ('A',1,8,3)")
        self.assertEqual(self.actions(), ["block"])
        self.add("old.zip", 2, 12)
        self.assertEqual(self.actions(), ["block"])
        self.add("same-time.zip", 3, 12)
        self.assertEqual(self.actions(), ["block"])

    def test_generated_tasks(self):
        with tempfile.TemporaryDirectory() as tmp:
            build.build(Path(tmp))
            code = (Path(tmp) / "silver.py").read_text()
            checks = (Path(tmp) / "reconcile.py").read_text()
            self.assertIn("merge_scada(spark, df_scada_silver, silver_table)", code)
            self.assertIn("whenMatchedUpdateAll(condition=SCADA_CHANGE)", code)
            self.assertNotIn("conflicting_revisions =", code)
            self.assertIn('F.max_by("qty", "source_modified_at")', checks)
            self.assertNotIn("bronze_count = ", checks)
