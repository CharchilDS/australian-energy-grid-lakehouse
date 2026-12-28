"""Main-only refresh with manual preview and two scheduled Apply dates."""
import argparse
import json
import os
import subprocess
import time
from datetime import date, datetime, timezone, timedelta
import csv
import io

from azure.core import MatchConditions
from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError
from refresh_policy import verify
from azure.identity import AzureCliCredential
from azure.storage.blob import BlobClient

from build import END, ROOT
from build_daily import STEPS, build_daily, daily_config
from incremental import plan_incremental, run_incremental
from ingest_nem import ACCOUNT_URL, CONTAINER

OUT = ROOT / ".backfill-run/daily"
HOST = "https://adb-7405611333957210.10.azuredatabricks.net"
STATE = "_control/daily/last-success.json"
JOB = daily_config()["resources"]["jobs"]["daily_refresh"]["name"]
HISTORY = "australian-energy-grid-historical-backfill"


def db(*args, capture=True):
    command = ["databricks", *args]
    if capture:
        command += ["-o", "json"]
    result = subprocess.run(command, cwd=OUT, check=True, text=True,
                            stdout=subprocess.PIPE if capture else None)
    if capture:
        return json.loads(result.stdout)


def check_idle():
    for name in (HISTORY, JOB):
        for job in db("jobs", "list", "--name", name):
            if db("jobs", "list-runs", "--job-id", str(job["job_id"]), "--active-only"):
                raise RuntimeError(f"Active run for {name}. Inspect it before refreshing.")


def read_state(blob):
    try:
        download = blob.download_blob()
    except ResourceNotFoundError as exc:
        if getattr(exc, "error_code", None) != "BlobNotFound":
            raise
        return END, None
    saved = json.loads(download.readall())
    last = date.fromisoformat(saved["through_date"])
    if last < END:
        raise ValueError("Unexpected watermark before the verified historical baseline")
    return last, download.properties.etag


def wait_for_reports(run_id, through):
    deadline = time.monotonic() + 7500
    previous = None
    while time.monotonic() < deadline:
        run = db("jobs", "get-run", str(run_id))
        state = run["state"]["life_cycle_state"]
        tasks = {t["task_key"]: t for t in run.get("tasks", [])}
        progress = {k: t["state"].get("result_state") or t["state"]["life_cycle_state"]
                    for k, t in tasks.items()}
        if (state, progress) != previous:
            print(state, progress, flush=True)
            previous = state, progress
        if state == "TERMINATED":
            break
        if state in ("SKIPPED", "INTERNAL_ERROR", "BLOCKED"):
            raise RuntimeError(f"Inspect Databricks run {run_id}: {state}")
        time.sleep(30)
    else:
        raise TimeoutError(f"Inspect run {run_id}. It may still be active.")
    if run["state"].get("result_state") != "SUCCESS" or progress != dict.fromkeys(STEPS, "SUCCESS"):
        raise RuntimeError(f"Run {run_id} did not complete all four tasks successfully")

    def report(key):
        output = db("jobs", "get-run-output", str(tasks[key]["run_id"]))["notebook_output"]
        return json.loads(output["result"])

    silver, gold = report("reconcile"), report("gold")
    if (silver["through_date"] != through
            or gold["through_date"] != through
            or gold["fact_market_intervals"]["rows"] != silver["nem_price_demand"] + silver["wem_operational_demand"]
            or gold["fact_facility_energy"]["rows"] != silver["wem_facility_scada_readings"]
            or gold["duck_curve_days"] <= 0):
        raise ValueError("Run reports disagree. Watermark unchanged.")
    return {"through_date": through, "run_id": run_id, "silver": silver, "gold": gold}


def demand_cutoff(snapshots, days, last):
    """A trading day runs from 08:00 AWST through 07:55 the next morning."""
    step = timedelta(minutes=5)
    first = datetime.combine(days[0], datetime.min.time()) + timedelta(hours=8)
    stop = first + timedelta(days=len(days))
    slots = set()
    for year in sorted({day.year for day in days}):
        with io.TextIOWrapper(io.BytesIO(snapshots[year]), encoding="utf-8-sig", newline="") as stream:
            for row in csv.DictReader(stream):
                stamp = datetime.strptime(row["Dispatch Interval"].strip(), "%d/%m/%Y %H:%M:%S")
                if not first <= stamp < stop:
                    continue
                if stamp in slots or stamp.second or stamp.minute % 5 or not row["Operational Demand"].strip():
                    raise ValueError(f"Invalid or duplicate demand interval at {stamp} AWST")
                slots.add(stamp)
    if not slots:
        raise ValueError("No demand intervals in the planned window. Check the annual feed.")
    latest = max(slots)
    absent = int((stop - first) / step) - len(slots)
    print(f"Demand snapshot: latest in window {latest} AWST, missing intervals {absent}", flush=True)
    if first + (len(slots) - 1) * step != latest:
        gap = next(first + i * step for i in range(len(slots)) if first + i * step not in slots)
        raise ValueError(f"Interior demand gap at {gap} AWST. Refusing to shorten coverage.")
    complete = first.date() + timedelta(days=len(slots) // 288 - 1)
    if complete < last:
        raise ValueError("Demand snapshot would regress verified coverage.")
    if complete < days[-1]:
        print(f"Pending demand days: {complete + timedelta(days=1)} through {days[-1]}", flush=True)
    return complete


def refresh(blob, now, apply, run_id):
    last, etag = read_state(blob)
    days = plan_incremental(now, 7, last)[3]
    through = days[-1].isoformat()
    print(f"Last complete: {last}. Required coverage: {through}", flush=True)
    if len(days) > 31 and apply:
        raise ValueError("Catch-up exceeds 31 trading days. Review the gap before live ingestion.")
    if apply:
        check_idle()
    snapshots = run_incremental(now, 7, last, dry_run=not apply)
    if not apply:
        print("Preview complete. No landing writes, deployment or job run.")
        return
    through = demand_cutoff(snapshots, days, last).isoformat()
    print(f"Coverage to validate before Gold: {through}", flush=True)
    check_idle()
    db("bundle", "deploy", "-t", "daily", capture=False)
    summary = db("bundle", "summary", "-t", "daily")
    job_id = int(summary["resources"]["jobs"]["daily_refresh"]["id"])
    if db("jobs", "get", str(job_id))["settings"]["name"] != JOB:
        raise RuntimeError("Unexpected deployed job")
    payload = {"job_id": job_id, "job_parameters": {"through_date": through},
               "idempotency_token": f"energy-daily-{run_id}"}
    remote = db("api", "post", "/api/2.2/jobs/run-now", "--json", json.dumps(payload))["run_id"]
    print(f"{HOST}/jobs/{job_id}/runs/{remote}", flush=True)
    result = wait_for_reports(remote, through)
    result["requested_through"] = days[-1].isoformat()
    print(json.dumps(result, indent=2))
    condition = {} if etag is None else dict(overwrite=True, etag=etag,
                                             match_condition=MatchConditions.IfNotModified)
    blob.upload_blob(json.dumps(result).encode(), **condition)
    print("Recorded successful coverage through", through)


def claim_slot(credential, slot, run_id):
    # An atomic create reserves the date even if the deployment later fails.
    with BlobClient(ACCOUNT_URL, CONTAINER, f"_control/daily/scheduled/{slot}.json",
                    credential=credential) as marker:
        try:
            marker.upload_blob(json.dumps({"date": slot, "run": run_id}).encode(), overwrite=False)
        except ResourceExistsError:
            print(f"Scheduled refresh already claimed for {slot}. Skipping duplicate.")
            return False
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("preview", "apply"), default="preview")
    args = parser.parse_args()
    env = os.environ
    if (env["GITHUB_REPOSITORY"] != "CharchilDS/australian-energy-grid-lakehouse"
            or env["GITHUB_REF"] != "refs/heads/main"
            or env["DATABRICKS_HOST"] != HOST or env["DATABRICKS_AUTH_TYPE"] != "azure-cli"):
        raise SystemExit("Expected main workflow and project workspace")
    verify(env, args.mode, datetime.now(timezone.utc))
    build_daily(OUT)
    me = db("current-user", "me")
    client = me.get("applicationId") or me.get("userName")
    if not client or client.lower() != env["EXPECTED_CLIENT"].lower():
        raise SystemExit("Unexpected workspace identity")
    db("bundle", "validate", "--strict", "-t", "daily", capture=False)
    with AzureCliCredential() as credential, BlobClient(
        ACCOUNT_URL, CONTAINER, STATE, credential=credential
    ) as blob:
        now = datetime.now(timezone.utc)
        verify(env, args.mode, now)
        run_id = env["GITHUB_RUN_ID"]
        slot = env.get("SCHEDULE_SLOT")
        if slot:
            if not claim_slot(credential, slot, run_id):
                return
            run_id = "scheduled-" + slot
        refresh(blob, now, args.mode == "apply", run_id)


if __name__ == "__main__":
    main()
