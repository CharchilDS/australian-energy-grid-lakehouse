import argparse
import hashlib
from urllib.request import urlopen

from azure.core.exceptions import ResourceExistsError
from azure.identity import AzureCliCredential
from azure.storage.blob import BlobClient


ACCOUNT_URL = "https://stcharchilenergygrid.blob.core.windows.net"
CONTAINER = "landing"
SOURCE_BASE = "https://www.nemweb.com.au/Reports/CURRENT/WebData/NEM/PRICEANDDEMAND"


def land_month(region, year, month):
    period = f"{year:04d}{month:02d}"
    filename = f"PRICE_AND_DEMAND_{period}_{region}.CSV"
    source_url = f"{SOURCE_BASE}/{filename}"
    blob_path = f"nem/{region}/{year:04d}/{month:02d}/{filename}"

    with urlopen(source_url, timeout=60) as response:
        content = response.read()

    header = content.decode("utf-8-sig").splitlines()[:1]
    if not header or "SETTLEMENTDATE" not in header[0].split(","):
        raise ValueError(f"Expected a NEM price and demand CSV from {source_url}")

    digest = hashlib.sha256(content).hexdigest()

    with AzureCliCredential() as credential:
        with BlobClient(ACCOUNT_URL, CONTAINER, blob_path, credential=credential) as blob:
            try:
                blob.upload_blob(content, overwrite=False, metadata={"sha256": digest})
                result = "Uploaded"
            except ResourceExistsError:
                stored_content = blob.download_blob().readall()
                if hashlib.sha256(stored_content).hexdigest() != digest:
                    raise SystemExit(
                        f"Source content has changed: {source_url}\n"
                        f"Existing Azure file preserved: {CONTAINER}/{blob_path}"
                    )
                result = "Skipped identical file"

    print(f"{result}: {CONTAINER}/{blob_path}")
    print(f"Bytes: {len(content):,} | SHA-256: {digest}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Land one AEMO NEM regional monthly CSV.")
    parser.add_argument("--region", required=True, choices=["NSW1", "VIC1", "QLD1", "SA1"])
    parser.add_argument("--year", required=True, type=int)
    parser.add_argument("--month", required=True, type=int, choices=range(1, 13))
    args = parser.parse_args()
    land_month(args.region, args.year, args.month)
