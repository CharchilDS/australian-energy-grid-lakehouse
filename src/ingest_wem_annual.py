import argparse
import csv
import io
from urllib.request import urlopen

from azure.identity import AzureCliCredential

from landing_storage import land_publication


ACCOUNT_URL = "https://stcharchilenergygrid.blob.core.windows.net"
CONTAINER = "landing"
SOURCE_BASE = "https://data.wa.aemo.com.au/public/public-data/datafiles"

FEEDS = {
    "market_clearing_prices": (
        "market-clearing-prices-csv",
        "MarketClearingPrices",
        "Energy Clearing Price",
    ),
    "operational_demand": (
        "operational-demand-withdrawal-csv",
        "OperationalDemandWithdrawal",
        "Operational Demand",
    ),
}


def land_annual_csv(feed, year, credential):
    source_directory, filename_prefix, measure = FEEDS[feed]
    filename = f"{filename_prefix}-{year}.csv"
    source_url = f"{SOURCE_BASE}/{source_directory}/{filename}"
    blob_path = f"wem/{feed}/{year}/{filename}"

    with urlopen(source_url, timeout=60) as response:
        content = response.read()

    with io.TextIOWrapper(io.BytesIO(content), encoding="utf-8-sig", newline="") as text:
        reader = csv.DictReader(text)
        missing = {"Dispatch Interval", measure} - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{filename} is missing columns: {sorted(missing)}")
        if next(reader, None) is None:
            raise ValueError(f"{filename} contains a header but no data rows.")

    result, stored_path = land_publication(
        ACCOUNT_URL, CONTAINER, blob_path, content, source_url, credential
    )
    print(f"{result}: {CONTAINER}/{stored_path}")
    print(f"Verified columns: Dispatch Interval, {measure} | Bytes: {len(content):,}")
    # Let the daily runner inspect the exact snapshot we just landed.
    if feed == "operational_demand":
        return content


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Land annual WA market CSV publications.")
    parser.add_argument("--year", required=True, type=int)
    args = parser.parse_args()

    with AzureCliCredential() as credential:
        for feed_name in FEEDS:
            land_annual_csv(feed_name, args.year, credential)
