import argparse
from datetime import date, timedelta

from azure.identity import AzureCliCredential

from ingest_nem import land_month
from ingest_wem_annual import FEEDS, land_annual_csv
from ingest_wem_scada import land_day


REGIONS = ("VIC1", "NSW1", "QLD1", "SA1")


def backfill(start, end):
    day_count = (end - start).days + 1
    days = [start + timedelta(days=offset) for offset in range(day_count)]
    months = sorted({(day.year, day.month) for day in days})
    years = sorted({day.year for day in days})

    nem_count = len(months) * len(REGIONS)
    annual_count = len(years) * len(FEEDS)
    print(
        f"Backfill {start} through {end}: "
        f"{nem_count} NEM monthly files, {annual_count} WA annual files, "
        f"{day_count} WA SCADA archives.",
        flush=True,
    )

    for year, month in months:
        for region in REGIONS:
            land_month(region, year, month)

    with AzureCliCredential() as credential:
        for year in years:
            for feed in FEEDS:
                land_annual_csv(feed, year, credential)

    for day in days:
        land_day(day)

    print(f"Backfill complete: {nem_count + annual_count + day_count} publications checked.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Land AEMO publications for an inclusive range of source dates."
    )
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    args = parser.parse_args()

    if args.end < args.start:
        parser.error("--end must be on or after --start.")

    backfill(args.start, args.end)
