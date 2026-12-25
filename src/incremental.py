import argparse
from datetime import date, datetime, timedelta, timezone
from urllib.error import HTTPError

from azure.identity import AzureCliCredential

from backfill import REGIONS
from ingest_nem import land_month
from ingest_wem_annual import FEEDS, land_annual_csv
from ingest_wem_scada import land_day


AWST = timezone(timedelta(hours=8))
AEST = timezone(timedelta(hours=10))


def recent_days(latest, count, last_complete=None):
    # Keep the revision window even when the last successful run was yesterday.
    if last_complete is not None:
        count = max(count, (latest - last_complete).days)
    return [latest - timedelta(days=offset) for offset in reversed(range(count))]


def plan_incremental(as_of, lookback_days, last_complete=None):
    if as_of.utcoffset() is None or lookback_days < 1:
        raise ValueError("Use an offset-aware timestamp and a positive lookback.")
    perth_now = as_of.astimezone(AWST)
    nem_now = as_of.astimezone(AEST)

    scada_lag = 1 if perth_now.hour >= 12 else 2
    latest_scada_day = perth_now.date() - timedelta(days=scada_lag)
    if last_complete is not None and last_complete > latest_scada_day:
        raise ValueError("Last complete trading day exceeds the SCADA publication cutoff.")
    scada_days = recent_days(latest_scada_day, lookback_days, last_complete)

    latest_nem_day = nem_now.date() - timedelta(days=1)
    nem_days = recent_days(latest_nem_day, lookback_days, last_complete)
    nem_months = sorted({(day.year, day.month) for day in nem_days})
    wem_years = sorted({day.year for day in scada_days})
    return nem_days, nem_months, wem_years, scada_days


def run_incremental(as_of, lookback_days, last_complete=None, dry_run=False):
    nem_days, nem_months, wem_years, scada_days = plan_incremental(
        as_of, lookback_days, last_complete
    )

    print(f"WA SCADA trading days: {scada_days[0]} through {scada_days[-1]}")
    print(f"NEM dates selecting monthly files: {nem_days[0]} through {nem_days[-1]}")
    monthly = len(nem_months) * len(REGIONS)
    annual = len(wem_years) * len(FEEDS)
    print(f"Planned checks: {monthly} NEM monthly, {annual} WEM annual, "
          f"{len(scada_days)} SCADA daily ({monthly + annual + len(scada_days)} total)")
    if dry_run:
        print("Dry run only. No publication availability or storage checks performed.")
        return

    missing = []
    completed = 0
    demand_snapshots = {}

    def check(label, uploader, *args):
        nonlocal completed
        try:
            result = uploader(*args)
        except HTTPError as error:
            if error.code != 404:
                raise
            missing.append(label)
            print(f"Source returned HTTP 404: {label}")
        else:
            completed += 1
            return result

    with AzureCliCredential() as credential:
        for year, month in nem_months:
            for region in REGIONS:
                check(f"NEM {region} {year}-{month:02d}", land_month, region, year, month, credential)
        for year in wem_years:
            for feed in FEEDS:
                snapshot = check(f"WA {feed} {year}", land_annual_csv, feed, year, credential)
                if feed == "operational_demand":
                    demand_snapshots[year] = snapshot

        for day in scada_days:
            check(f"WA SCADA {day}", land_day, day, credential)

    print(f"Incremental run: {completed} publications checked; {len(missing)} unavailable.")
    if missing:
        raise SystemExit("Incomplete run. Recheck these publications: " + ", ".join(missing))
    return demand_snapshots


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Revisit recent AEMO publications.")
    parser.add_argument("--lookback-days", type=int, default=7)
    parser.add_argument("--last-complete", type=date.fromisoformat,
                        help="Last fully reconciled publication day across both markets (YYYY-MM-DD).")
    parser.add_argument("--dry-run", action="store_true", help="Preview selection offline.")
    parser.add_argument(
        "--as-of",
        type=datetime.fromisoformat,
        help="Optional ISO timestamp with UTC offset for replaying a selection window.",
    )
    args = parser.parse_args()

    if args.lookback_days < 1:
        parser.error("--lookback-days must be at least 1.")

    as_of = args.as_of or datetime.now(timezone.utc)
    if as_of.utcoffset() is None:
        parser.error("--as-of must include a UTC offset.")

    run_incremental(as_of, args.lookback_days, args.last_complete, args.dry_run)
