"""Compile the unscheduled daily Lakeflow bundle offline or validate with Azure CLI sign-in."""
import argparse
import json
import subprocess
from build import ROOT, build
from build_gold import build_gold

STEPS = ("bronze", "silver", "reconcile", "gold")


def daily_config():
    tasks = []
    for index, key in enumerate(STEPS):
        task = {
            "task_key": key,
            "notebook_task": {"notebook_path": f"./{key}.py"},
            "run_if": "ALL_SUCCESS",
        }
        if index:
            task["depends_on"] = [{"task_key": STEPS[index - 1]}]
        tasks.append(task)
    return {
        "bundle": {"name": "australian-energy-grid-daily"},
        "targets": {"daily": {"default": True}},
        "sync": {"include": [f"{key}.py" for key in STEPS]},
        "resources": {"jobs": {"daily_refresh": {
            "name": "australian-energy-grid-daily-refresh",
            "max_concurrent_runs": 1,
            "timeout_seconds": 7200,
            "performance_target": "STANDARD",
            "parameters": [{"name": "through_date", "default": ""}],
            "tasks": tasks,
        }}},
    }


def build_daily(out):
    config = daily_config()
    # Keep local deployment state distinct from the historical bundle.
    if out.resolve() == (ROOT / ".backfill-run/bundle").resolve():
        raise ValueError("Cannot write daily files to historical deployment directory")
    build(out, daily=True)
    build_gold(out)
    # JSON syntax is valid YAML and can be schema-tested without another dependency.
    (out / "databricks.yml").write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")


def validate_daily(destination):
    from run import workspace_env

    env = workspace_env()
    for label, args in (
        ("Workspace authentication", ["current-user", "me"]),
        ("Strict daily validation", ["bundle", "validate", "--strict", "-t", "daily"]),
    ):
        print(label, flush=True)
        result = subprocess.run(["databricks", *args], cwd=destination, env=env,
                                stdout=subprocess.DEVNULL if args[0] == "current-user" else None)
        if result.returncode:
            raise SystemExit(f"{label} failed. See the CLI diagnostic above.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--validate", action="store_true",
                        help="Also validate against the signed-in Azure Databricks workspace.")
    args = parser.parse_args()
    destination = ROOT / ".backfill-run/daily"
    build_daily(destination)
    print("Daily bundle compiled:", destination, flush=True)
    print(" -> ".join(STEPS), flush=True)
    if args.validate:
        validate_daily(destination)
        print("Workspace validation passed. No deployment, schedule or job run.")
    else:
        print("Offline only. No deployment, schedule or job run.")
