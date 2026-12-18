import argparse
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError

from azure.identity import AzureCliCredential

from backfill import REGIONS
from ingest_nem import land_month
from ingest_wem_annual import FEEDS, land_annual_csv
from ingest_wem_scada import land_day


AWST = timezone(timedelta(hours=8))
AEST = timezone(timedelta(hours=10))


def recent_days(latest, count):
    return [latest - timedelta(days=offset) for offset in reversed(range(count))]


def run_incremental(as_of, lookback_days):
    perth_now = as_of.astimezone(AWST)
    nem_now = as_of.astimezone(AEST)

    scada_lag = 1 if perth_now.hour >= 12 else 2
    latest_scada_day = perth_now.date() - timedelta(days=scada_lag)
    scada_days = recent_days(latest_scada_day, lookback_days)

    latest_nem_day = nem_now.date() - timedelta(days=1)
    nem_days = recent_days(latest_nem_day, lookback_days)
    nem_months = sorted({(day.year, day.month) for day in nem_days})
    wem_years = sorted({day.year for day in scada_days})

    print(f"WA SCADA trading days: {scada_days[0]} through {scada_days[-1]}")
    print(f"NEM dates selecting monthly files: {nem_days[0]} through {nem_days[-1]}")

    missing = []
    completed = 0

    def check(label, uploader, *args):
        nonlocal completed
        try:
            uploader(*args)
        except HTTPError as error:
            if error.code != 404:
                raise
            missing.append(label)
            print(f"Source returned HTTP 404: {label}")
        else:
            completed += 1

    for year, month in nem_months:
        for region in REGIONS:
            check(f"NEM {region} {year}-{month:02d}", land_month, region, year, month)

    with AzureCliCredential() as credential:
        for year in wem_years:
            for feed in FEEDS:
                check(f"WA {feed} {year}", land_annual_csv, feed, year, credential)

    for day in scada_days:
        check(f"WA SCADA {day}", land_day, day)

    print(f"Incremental run: {completed} publications checked; {len(missing)} unavailable.")
    if missing:
        raise SystemExit("Incomplete run. Recheck these publications: " + ", ".join(missing))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Revisit recent AEMO publications.")
    parser.add_argument("--lookback-days", type=int, default=7)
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

    run_incremental(as_of, args.lookback_days)
