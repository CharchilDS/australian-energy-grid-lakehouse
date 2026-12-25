"""Offline fixtures for WEM annual price and demand selection."""
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "automation"))
import build
from annual_revisions import ANNUAL_FIELDS, ANNUAL_METADATA, annual_conditions, annual_selection

PRICE = "energy_prod.silver.wem_market_clearing_prices"
DEMAND = "energy_prod.silver.wem_operational_demand"


class AnnualTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)

    def start(self, table=PRICE):
        self.table = table
        self.fields = ANNUAL_FIELDS[table]
        for name in ("annual_candidates", "saved"):
            self.db.execute(f"CREATE TABLE {name}(dispatch_interval_utc, source_file, "
                            f"publication_extracted_at, {','.join(self.fields)})")

    def add(self, path, stamp, interval=1, saved=False, **values):
        assert set(values).issubset(self.fields)
        defaults = dict(failure_reason=None, reconciliation_status="EXACT")
        row = [interval, path, stamp] + [
            values.get(k, defaults.get(k, 0)) for k in self.fields]
        name = "saved" if saved else "annual_candidates"
        self.db.execute(f"INSERT INTO {name} VALUES ({','.join('?' for _ in row)})", row)

    def actions(self):
        invalid, update = annual_conditions(self.table)
        sql = f"""
            SELECT CASE WHEN {invalid} THEN 'block'
                        WHEN target.dispatch_interval_utc IS NULL THEN 'insert'
                        WHEN {update} THEN 'update' ELSE 'skip' END
            FROM ({annual_selection(self.table)}) source FULL OUTER JOIN saved target
            ON source.dispatch_interval_utc = target.dispatch_interval_utc
            ORDER BY source.dispatch_interval_utc
        """
        # SQLite IS has the same null-safe equality semantics for these fixtures.
        return [r[0] for r in self.db.execute(sql.replace('<=>', 'IS'))]

    def test_sparse_extraction_metadata(self):
        self.db.execute("CREATE TABLE annual_profile(source_file, extracted_at, parsed_extracted_at)")
        self.db.executemany("INSERT INTO annual_profile VALUES (?,?,?)", [
            ('ok','t',1), ('ok','',None), ('ok',None,None), ('ok','t',1),
            ('missing',None,None), ('malformed','t',1), ('malformed','oops',None),
            ('ambiguous','t',1), ('ambiguous','u',2)])
        self.assertEqual({r[0] for r in self.db.execute(ANNUAL_METADATA)},
                         {'missing','malformed','ambiguous'})

    def test_newer_unchanged_skipped_negative_correction_and_append(self):
        self.start()
        for i in (1, 2, 3):
            self.add('old', 1, i, saved=True)
            self.add('old', 1, i)
        self.add('new', 2, 1)
        self.add('new', 2, 2, energy_clearing_price=-10)
        self.add('new', 2, 4)
        self.assertEqual(self.actions(), ['skip', 'update', 'skip', 'insert'])

    def test_nullable_failure_and_ancillary_changes(self):
        self.start()
        self.add('old', 1, saved=True, failure_reason='failure', has_market_failure=1)
        self.add('new', 2)
        self.add('old', 1, 2, saved=True)
        self.add('new', 2, 2, rocof_clearing_price=-1)
        self.assertEqual(self.actions(), ['update', 'update'])

    def test_matching_copies_and_conflicting_ties(self):
        self.start()
        for path in ['b', 'a']:
            self.add(path, 2)
            self.add(path, 2, 2, failure_reason=None if path=='a' else 'failure')
        self.add('late', 1, energy_clearing_price=19)
        self.assertEqual(self.actions(), ['insert','block'])

    def test_duplicate_within_older_file(self):
        self.start()
        self.add('old', 1)
        self.add('old', 1)
        self.add('new', 2)
        self.assertEqual(self.actions(), ['block'])

    def test_missing_older_or_conflicting_source(self):
        self.start()
        for i in range(1,4):
            self.add('saved', 3, i, saved=True)
        self.add('late', 2, 1)
        self.add('same', 3, 2, energy_clearing_price=-1)
        self.assertEqual(self.actions(), ['block']*3)

    def test_demand_reconciliation_and_rerun(self):
        self.start(DEMAND)
        self.add('a', 1, 1, reconciliation_status='MISMATCH')
        self.add('b', 2, 1, reconciliation_status='WITHIN_TOLERANCE')
        self.add('b', 2, 1, saved=True, reconciliation_status='WITHIN_TOLERANCE')
        self.add('b', 2, 2, reconciliation_status='MISMATCH')
        self.add('a', 1, 3, saved=True)
        self.add('b', 2, 3, operational_demand_mw=10, unscheduled_operational_demand_mw=10)
        self.assertEqual(self.actions(), ['skip','block','update'])

    def test_generated_bundle(self):
        with tempfile.TemporaryDirectory() as tmp:
            build.build(Path(tmp))
            code = (Path(tmp) / 'silver.py').read_text()
            self.assertEqual(code.count('def merge_annual('), 1)
            for feed in ['prices','demand']:
                self.assertIn(f'merge_annual(spark, df_wem_{feed}_profile, '
                              f'df_wem_{feed}_silver, silver_table)', code)
            self.assertNotIn('revision_rank', code)
