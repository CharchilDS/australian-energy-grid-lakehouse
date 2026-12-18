import argparse
import io
import json
from datetime import date
from urllib.request import urlopen
from zipfile import ZipFile

from azure.identity import AzureCliCredential

from landing_storage import land_publication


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

    with AzureCliCredential() as credential:
        result, stored_path = land_publication(
            ACCOUNT_URL, CONTAINER, blob_path, content, source_url, credential
        )

    print(f"{result}: {CONTAINER}/{stored_path}")
    print(f"JSON member: {member_name}")
    print(f"Facility readings: {len(readings):,}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Land one daily WA facility SCADA archive.")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    land_day(args.date)
