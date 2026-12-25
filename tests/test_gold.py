import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "automation"))
import build_gold
import gold_checks as g


class GoldBuild(unittest.TestCase):
    def test_offline_artifact(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            build_gold.build_gold(out)
            text = (out / "gold.py").read_text(encoding="utf-8")
            self.assertEqual([p.name for p in out.iterdir()], ["gold.py"])
            self.assertNotRegex(text, r"(?i)\b(?:CREATE|ALTER|DROP)\s+(?:OR REPLACE\s+)?(?:TABLE|VIEW|SCHEMA)\b")
            self.assertEqual(text.count("MERGE INTO energy_prod.gold."), 6)
            self.assertIn('spark.table("energy_prod.gold.vw_daily_duck_curve")', text)
            self.assertIn('spark.conf.set("spark.sql.session.timeZone", "UTC")', text)
            for marker in ("1558080", "22644576", "5410", "== 79", "== 89",
                           ".show(", "toPandas", "matplotlib", "rerun =", "2026-12-17"):
                self.assertNotIn(marker, text)
            self.assertLess(text.index("energy_count = check_stage"), text.index('merge_and_check("fact_market'))
            self.assertTrue(text.strip().endswith("dbutils.notebook.exit(json.dumps(report))"))
            build_gold.build_gold(out)
            self.assertEqual(text, (out / "gold.py").read_text(encoding="utf-8"))

    def test_missing_cell_boundary_fails_build(self):
        original = build_gold.cells

        def changed(layer, prefix):
            cells = original(layer, prefix)
            if prefix == '05_04':
                cells[3] = ''
            return cells

        with tempfile.TemporaryDirectory() as tmp, patch.object(build_gold, "cells", changed):
            with self.assertRaisesRegex(ValueError, 'section boundary'):
                build_gold.build_gold(Path(tmp))

    def test_growing_dimension_and_duplicate_guard(self):
        g.check_counts("facilities", 80, 80, 80)
        for args in [(80, 79, 79), (80, 80, 79), (80, 81, 80), (0, 0, 0)]:
            with self.assertRaises(ValueError):
                g.check_counts("facilities", *args)

    def test_eligibility_from_distinct_market_slots(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE dim_time(time_key INT, hour_of_day INT);
            CREATE TABLE fact_market_intervals(region_key INT, date_key INT, time_key INT);
        """)
        db.executemany("INSERT INTO dim_time VALUES (?,?)", [(i, i//12) for i in range(288)])
        for region, day, slots in [
            (1, 20270101, range(288)),
            (5, 20240101, range(96, 288)),
            (5, 20261218, range(96)),
            (3, 20270101, [i for i in range(288) if i != 120] + [121]),
            (2, 20270101, [i for i in range(288) if i != 251]),
        ]:
            db.executemany("INSERT INTO fact_market_intervals VALUES (?,?,?)",
                           [(region, day, i) for i in slots])
        self.assertEqual(set(db.execute(g.ELIGIBLE_DAYS.replace("energy_prod.gold.", ""))),
                         {(1, 20270101), (5, 20240101)})

    def test_merge_rejects_changed_measurements_despite_equal_counts(self):
        spark, stage = Mock(), Mock()
        spark.table.return_value.count.return_value = 10
        stage.columns = ['quantity_mwh']
        stage.exceptAll.return_value.take.return_value = [1]
        with patch.object(g, "spark", spark, create=True):
            with self.assertRaisesRegex(ValueError, "target rows differ"):
                g.merge_and_check("fact_facility_energy", "merge", stage, 10)
        spark.sql.assert_called_once_with("merge")

    def test_incomplete_price_windows_are_reported(self):
        spark = Mock()
        spark.sql.return_value.count.return_value = 6000
        daily = spark.table.return_value
        daily.agg.return_value.first.return_value = (6000, 6000, 5, 0, 13)
        spark.sql.return_value.join.return_value.take.return_value = []
        with patch.object(g, "spark", spark, create=True), patch.object(g,"F",create=True), \
                patch.dict(g.report, dim_region=5):
            g.check_daily_view()
            self.assertEqual(g.report['incomplete_price_windows'], 13)
            daily.agg.return_value.first.return_value = (6000, 6000, 5, 1, 13)
            with self.assertRaises(ValueError):
                g.check_daily_view()
