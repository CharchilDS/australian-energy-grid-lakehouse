import argparse
import hashlib
import io
import json
from datetime import date
from urllib.request import urlopen
from zipfile import ZipFile

from azure.core.exceptions import ResourceExistsError
from azure.identity import AzureCliCredential
from azure.storage.blob import BlobClient


ACCOUNT_URL = "https://stcharchilenergygrid.blob.core.windows.net"
CONTAINER = "landing"
SOURCE_BASE = "https://data.wa.aemo.com.au/public/market-data/wemde/facilityScada/previous"


def land_day(trading_day):
    filename = f"FacilityScada_{trading_day:%Y%m%d}.zip"
    source_url = f"{SOURCE_BASE}/{filename}"
    blob_path = f"wem/facility_scada/{trading_day:%Y/%m/%d}/{filename}"
    member_name = f"SCADA_{trading_day.isoformat()}.json"

    with urlopen(source_url, timeout=60) as response:
        content = response.read()

    with ZipFile(io.BytesIO(content)) as archive:
        with archive.open(member_name) as member:
            document = json.load(member)

    readings = document["data"]["facilityScadaDispatchIntervals"]
    if not isinstance(readings, list) or not readings:
        raise ValueError(f"No facility readings found in {member_name}")

    digest = hashlib.sha256(content).hexdigest()
    with AzureCliCredential() as credential:
        with BlobClient(ACCOUNT_URL, CONTAINER, blob_path, credential=credential) as blob:
            try:
                blob.upload_blob(content, overwrite=False, metadata={"sha256": digest})
                result = "Uploaded"
            except ResourceExistsError:
                stored = blob.download_blob().readall()
                if hashlib.sha256(stored).hexdigest() != digest:
                    raise SystemExit(
                        f"Archive bytes have changed: {source_url}\n"
                        f"Existing Azure archive preserved: {CONTAINER}/{blob_path}"
                    )
                result = "Skipped identical archive"

    print(f"{result}: {CONTAINER}/{blob_path}")
    print(f"JSON member: {member_name}")
    print(f"Facility readings: {len(readings):,}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Land one daily WA facility SCADA archive.")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    land_day(args.date)
