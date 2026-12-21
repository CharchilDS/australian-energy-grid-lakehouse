import argparse
from contextlib import nullcontext
import csv
import hashlib
import io
from urllib.request import urlopen

from azure.identity import AzureCliCredential

from landing_storage import land_publication


ACCOUNT_URL = "https://stcharchilenergygrid.blob.core.windows.net"
CONTAINER = "landing"
SOURCE_BASE = "https://www.nemweb.com.au/Reports/CURRENT/WebData/NEM/PRICEANDDEMAND"


def land_month(region, year, month, credential=None):
    filename = f"PRICE_AND_DEMAND_{year:04d}{month:02d}_{region}.CSV"
    source_url = f"{SOURCE_BASE}/{filename}"
    blob_path = f"nem/{region}/{year:04d}/{month:02d}/{filename}"

    with urlopen(source_url, timeout=60) as response:
        content = response.read()

    with io.TextIOWrapper(io.BytesIO(content), encoding="utf-8-sig", newline="") as text:
        header = next(csv.reader(text), [])
        if "SETTLEMENTDATE" not in header:
            raise ValueError(f"Expected a NEM price and demand CSV from {source_url}")

    with (AzureCliCredential() if credential is None else nullcontext(credential)) as credential:
        result, stored_path = land_publication(
            ACCOUNT_URL, CONTAINER, blob_path, content, source_url, credential
        )

    print(f"{result}: {CONTAINER}/{stored_path}")
    print(f"Bytes: {len(content):,} | SHA-256: {hashlib.sha256(content).hexdigest()}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Land one AEMO NEM regional monthly CSV.")
    parser.add_argument("--region", required=True, choices=["NSW1", "VIC1", "QLD1", "SA1"])
    parser.add_argument("--year", required=True, type=int)
    parser.add_argument("--month", required=True, type=int, choices=range(1, 13))
    args = parser.parse_args()
    land_month(args.region, args.year, args.month)
