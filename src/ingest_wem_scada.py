import argparse
from contextlib import nullcontext
import io
import json
from datetime import date
from urllib.error import HTTPError
from urllib.request import urlopen
from zipfile import ZipFile

from azure.identity import AzureCliCredential

from landing_storage import land_publication


ACCOUNT_URL = "https://stcharchilenergygrid.blob.core.windows.net"
CONTAINER = "landing"
SOURCE_BASE = "https://data.wa.aemo.com.au/public/market-data/wemde/facilityScada"


def fetch_scada(trading_day):
    zip_name = f"FacilityScada_{trading_day:%Y%m%d}.zip"
    json_name = f"SCADA_{trading_day.isoformat()}.json"
    zip_url = f"{SOURCE_BASE}/previous/{zip_name}"

    try:
        with urlopen(zip_url, timeout=60) as response:
            content = response.read()
    except HTTPError as error:
        if error.code != 404:
            raise
    else:
        with ZipFile(io.BytesIO(content)) as archive:
            with archive.open(json_name) as member:
                document = json.load(member)
        return zip_name, zip_url, content, document

    json_url = f"{SOURCE_BASE}/current/{json_name}"
    with urlopen(json_url, timeout=60) as response:
        content = response.read()
    return json_name, json_url, content, json.loads(content)


def land_day(trading_day, credential=None):
    filename, source_url, content, document = fetch_scada(trading_day)
    readings = document["data"]["facilityScadaDispatchIntervals"]
    if not isinstance(readings, list) or not readings:
        raise ValueError(f"No facility readings found in {filename}")

    blob_path = f"wem/facility_scada/{trading_day:%Y/%m/%d}/{filename}"
    with (AzureCliCredential() if credential is None else nullcontext(credential)) as credential:
        result, stored_path = land_publication(
            ACCOUNT_URL, CONTAINER, blob_path, content, source_url, credential
        )

    print(f"{result}: {CONTAINER}/{stored_path}")
    print(f"Source: {source_url}")
    print(f"Facility readings: {len(readings):,}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Land one daily WA facility SCADA publication.")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    land_day(args.date)
