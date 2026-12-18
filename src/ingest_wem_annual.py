import argparse
import csv
import hashlib
import io
from urllib.request import urlopen

from azure.core.exceptions import ResourceExistsError
from azure.identity import AzureCliCredential
from azure.storage.blob import BlobClient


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

    digest = hashlib.sha256(content).hexdigest()
    with BlobClient(ACCOUNT_URL, CONTAINER, blob_path, credential=credential) as blob:
        try:
            blob.upload_blob(content, overwrite=False, metadata={"sha256": digest})
            result = "Uploaded"
        except ResourceExistsError:
            stored = blob.download_blob().readall()
            if hashlib.sha256(stored).hexdigest() != digest:
                raise SystemExit(
                    f"Source publication changed: {source_url}\n"
                    f"Existing Azure file preserved: {CONTAINER}/{blob_path}"
                )
            result = "Skipped identical file"

    print(f"{result}: {CONTAINER}/{blob_path}")
    print(f"Verified columns: Dispatch Interval, {measure} | Bytes: {len(content):,}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Land annual WA market CSV publications.")
    parser.add_argument("--year", required=True, type=int)
    args = parser.parse_args()

    with AzureCliCredential() as credential:
        for feed_name in FEEDS:
            land_annual_csv(feed_name, args.year, credential)
