import ast
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "automation"))
import run


class Pipeline(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        work = Path(tmp.name)
        cfg = patch.multiple(run, WORK=work, STATE=work/"active.json", BUNDLE=work/"bundle")
        cfg.start()
        self.addCleanup(cfg.stop)
        run.build(run.BUNDLE)
        self.commands = []

    def fake(self, tool, *args, **kwargs):
        self.commands.append(args[:2])
        return json.dumps({
            ("bundle","summary"): {"resources":{"jobs":{"historical":{"id":"3"}}}},
            ("jobs","run-now"): {"run_id": 45},
            ("jobs","get-run"): {"state":{"life_cycle_state":"TERMINATED","result_state":"SUCCESS"},
                "tasks":[{"task_key":"reconcile","run_id":46,
                          "state":{"life_cycle_state":"TERMINATED","result_state":"SUCCESS"}}]},
            ("jobs","get-run-output"): {"notebook_output":{"result":'{"missing_demand":0}'}}
        }.get(args[:2], {}))

    def test_build(self):
        bronze = (run.BUNDLE/"bronze.py").read_text()
        silver = (run.BUNDLE/"silver.py").read_text()
        self.assertEqual(bronze.count("query.awaitTermination()"),5)
        self.assertEqual(bronze.count("checkpointLocation"),5)
        # Two WEM feeds share one merge helper. Count executed paths, not source lines.
        tree = ast.parse(silver)
        helpers = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}

        def merges(node):
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Attribute) and node.func.attr == "execute":
                    return 1
                if isinstance(node.func, ast.Name) and node.func.id in helpers:
                    return sum(merges(stmt) for stmt in helpers[node.func.id].body)
            return sum(merges(child) for child in ast.iter_child_nodes(node))

        self.assertEqual(sum(merges(stmt) for stmt in tree.body
                             if not isinstance(stmt, ast.FunctionDef)), 4)
        self.assertNotIn("198144",silver)
        self.assertNotIn("display(",silver)
        self.assertNotIn("overwrite",bronze.lower())

    @patch.object(run,"workspace",return_value="https://test.invalid")
    @patch.object(run,"land")
    def test_resumes(self, land, _):
        with patch.object(run,"cli",side_effect=self.fake):
            run.execute()
            self.assertEqual(land.call_count,2)
            self.assertTrue((run.WORK/"report-45.json").is_file())
            run.save(run.STATE,dict(host="https://test.invalid",job=3,run=45))
            run.execute()
            self.assertEqual(land.call_count,2)
            self.assertEqual(self.commands.count(("jobs","run-now")),1)

    @patch.object(run,"workspace",return_value="https://test.invalid")
    @patch.object(run,"land",side_effect=RuntimeError("pilot failed"))
    def test_failed_landing(self, *_):
        with patch.object(run,"cli",side_effect=self.fake), self.assertRaises(RuntimeError):
            run.execute()
        self.assertNotIn(("bundle","deploy"), self.commands)
        self.assertNotIn(("jobs","run-now"), self.commands)


if __name__ == "__main__":
    unittest.main()
