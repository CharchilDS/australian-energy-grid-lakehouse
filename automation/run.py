"""Start or resume the historical backfill from the project's Python environment."""
import argparse
import json
import os
import re
import shutil
import subprocess
import time
import uuid
from pathlib import Path

from build import START, END, PILOT, ROOT, build
from backfill_missing import run as land

WORK = ROOT / ".backfill-run"
BUNDLE = WORK / "bundle"
STATE = WORK / "active.json"


def cli(tool, *args, env=None, capture=True):
    exe = shutil.which(tool)
    if not exe:
        raise RuntimeError(f"Missing CLI: {tool}")
    result = subprocess.run([exe, *map(str, args)], cwd=ROOT if tool == "az" else BUNDLE, env=env, check=True,
                            stdout=subprocess.PIPE if capture else None, encoding="utf-8")
    return result.stdout.strip() if capture else None


def workspace():
    try:
        cli("az","account","show","-o","none")
    except subprocess.CalledProcessError:
        cli("az","login", "-o","none",capture=False)
    ids = json.loads(cli("az","resource","list","--resource-type","Microsoft.Databricks/workspaces",
                         "--name","adb-australian-energy-grid","--query","[].id","-o","json"))
    if len(ids) != 1:
        raise ValueError("Select the Azure subscription containing adb-australian-energy-grid.")
    host = cli("az","resource","show","--ids",ids[0],"--query","properties.workspaceUrl","-o","tsv")
    if not re.fullmatch(r"adb-[0-9]+\.[0-9]+\.azuredatabricks\.net", host):
        raise ValueError("Unexpected Azure workspace URL")
    return "https://" + host


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data,indent=2),encoding="utf-8")
    tmp.replace(path)


def workspace_env():
    host = workspace()
    print("Workspace:", host, flush=True)
    env = {k:v for k,v in os.environ.items() if not k.upper().startswith("DATABRICKS_")}
    empty = WORK / "empty.cfg"
    empty.touch()
    if empty.stat().st_size:
        raise ValueError("Expected an empty Databricks config at " + str(empty))
    env.update(DATABRICKS_HOST=host, DATABRICKS_AUTH_TYPE="azure-cli",
               DATABRICKS_CONFIG_FILE=str(empty.resolve()))
    return env


def execute():
    env = workspace_env()
    host = env["DATABRICKS_HOST"]
    def db(*args):
        return json.loads(cli("databricks",*args,"-o","json",env=env))
    def bundle(command):
        cli("databricks","bundle",command,env=env,capture=False)

    db("current-user","me")
    if STATE.exists():
        state = json.loads(STATE.read_text())
        if state["host"] != host:
            raise RuntimeError("Active run belongs to another workspace")
    else:
        bundle("validate")
        for table in ("nem_price_demand","wem_market_clearing_prices",
                      "wem_operational_demand","wem_facility_scada_readings"):
            db("tables","get","energy_prod.silver." + table)
        print("Starting January 2025 landing pilot", flush=True)
        land(*PILOT, True)
        print("Resuming full landing inventory", flush=True)
        land(START, END, True)
        bundle("deploy")
        job = db("bundle","summary")["resources"]["jobs"]["historical"]["id"]
        state = dict(host=host, job=job, token=str(uuid.uuid4()))
        save(STATE,state)
    if "run" not in state:
        state["run"] = db("jobs","run-now",state["job"],"--no-wait",
                          "--idempotency-token",state["token"])["run_id"]
        save(STATE,state)
    print(f"{host}/jobs/{state['job']}/runs/{state['run']}",flush=True)
    previous = None
    while True:
        run = db("jobs","get-run",state["run"])
        status = run["state"]["life_cycle_state"]
        tasks = {t["task_key"]:t for t in run.get("tasks",[])}
        progress = (status, {k:t["state"].get("result_state",t["state"]["life_cycle_state"])
                             for k,t in tasks.items()})
        if progress != previous:
            print(*progress,flush=True)
            previous = progress
        if status in ("TERMINATED","SKIPPED","INTERNAL_ERROR","BLOCKED"):
            break
        time.sleep(30)
    state["result"] = run["state"]
    state["tasks"] = {k:t["state"] for k,t in tasks.items()}
    success = state["result"].get("result_state") == "SUCCESS"
    if success:
        outcome = db("jobs","get-run-output",tasks["reconcile"]["run_id"])
        state["metrics"] = json.loads(outcome["notebook_output"]["result"])
    path = WORK / f"report-{state['run']}.json"
    save(path,state)
    STATE.unlink()
    print(json.dumps(state.get("metrics",state["tasks"]),indent=2), "\nReport:",path)
    if not success:
        raise SystemExit("Job failed. Inspect the reported task before retrying.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply",action="store_true",help="Land files, deploy and run one serverless job")
    args = parser.parse_args()
    build(BUNDLE)
    if args.apply:
        # Windows releases the file lock if the local monitor is interrupted.
        import msvcrt
        with (WORK / "launcher.lock").open("a+b") as lock:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            execute()
    else:
        print("Built notebooks only. No Azure operations requested.")
