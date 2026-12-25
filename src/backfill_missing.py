"""Fill missing publication slots only. Use incremental.py for revisions."""
import argparse
from datetime import date
from time import monotonic, sleep
from urllib.error import HTTPError, URLError

from azure.identity import AzureCliCredential
from azure.storage.blob import ContainerClient

from backfill import REGIONS
from ingest_nem import land_month
from ingest_wem_annual import ACCOUNT_URL, CONTAINER, FEEDS, land_annual_csv
from ingest_wem_scada import land_day
from publications import publications


def slots(start, end):
    uploaders = {"nem": land_month, "annual": land_annual_csv, "scada": land_day}
    prefixes = {feed: spec[1] for feed, spec in FEEDS.items()}
    for names, kind, args in publications(start, end, REGIONS, prefixes):
        yield names, uploaders[kind], args


def missing(plan, container):
    present = {b.name for prefix in ("nem/", "wem/")
               for b in container.list_blobs(name_starts_with=prefix) if b.size}
    return [task for task in plan if present.isdisjoint(task[0])]


def transfer(task, credential):
    paths, upload, args = task
    for attempt in range(3):
        try:
            upload(*args, credential=credential)
            return True
        except HTTPError as exc:
            if exc.code == 404:
                print("Unavailable:", paths[0], flush=True)
                return False
            if exc.code not in (408, 429, 500, 502, 503, 504) or attempt == 2:
                raise
            delay = exc.headers.get("Retry-After", "") if exc.headers else ""
            sleep(int(delay) if delay.isdigit() else 5 * (attempt + 1))
        except (URLError, TimeoutError, ConnectionError):
            if attempt == 2:
                raise
            sleep(5 * (attempt + 1))


def run(start, end, apply):
    plan = list(slots(start, end))
    with AzureCliCredential() as credential, ContainerClient(
        ACCOUNT_URL, CONTAINER, credential=credential
    ) as container:
        todo = missing(plan, container)
        print(f"{start} to {end}: {len(plan)} slots, {len(todo)} missing", flush=True)
        if not apply or not todo:
            return
        started = monotonic()
        consecutive_missing = 0
        for i, task in enumerate(todo, 1):
            print(f"[{i}/{len(todo)}] {task[0][0]}", flush=True)
            consecutive_missing = 0 if transfer(task, credential) else consecutive_missing + 1
            if consecutive_missing >= 3:
                raise SystemExit("Three consecutive unavailable sources. Check AEMO before resuming.")
        pending = missing(plan, container)
        print(f"Coverage: {len(plan)-len(pending)}/{len(plan)} slots in {monotonic()-started:.1f}s")
        if pending:
            raise SystemExit("Missing publications: " + ", ".join(t[0][0] for t in pending))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--apply", action="store_true", help="Upload missing publications")
    args = parser.parse_args()
    if args.end < args.start:
        parser.error("End must be on or after start")
    run(args.start, args.end, args.apply)
