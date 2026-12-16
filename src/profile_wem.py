import io
import json
from collections import Counter
from datetime import datetime
from urllib.request import urlopen
from zipfile import ZipFile

URL = (
    "https://data.wa.aemo.com.au/public/market-data/wemde/"
    "facilityScada/previous/FacilityScada_20241101.zip"
)
MEMBER = "SCADA_2024-11-01.json"


def main():
    with urlopen(URL, timeout=60) as response:
        archive_bytes = response.read()

    with ZipFile(io.BytesIO(archive_bytes)) as archive:
        with archive.open(MEMBER) as source:
            document = json.load(source)

    readings = document["data"]["facilityScadaDispatchIntervals"]
    if not readings:
        raise ValueError("The facility readings list is empty.")

    key_counts = Counter()
    for row_number, reading in enumerate(readings, start=1):
        code = reading["code"]
        timestamp = datetime.fromisoformat(reading["dispatchInterval"])
        if not code or timestamp.utcoffset() is None:
            raise ValueError(f"Reading {row_number} has an incomplete facility or time key.")
        key_counts[(code, timestamp)] += 1

    facilities = {code for code, timestamp in key_counts}
    intervals = {timestamp for code, timestamp in key_counts}
    first_interval = min(intervals)
    first_facilities = sorted(
        code for code, timestamp in key_counts if timestamp == first_interval
    )
    duplicates = [key for key, count in key_counts.items() if count > 1]

    print(f"Readings: {len(readings)}")
    print(f"Distinct facilities: {len(facilities)}")
    print(f"Distinct dispatch intervals: {len(intervals)}")
    print(f"First interval: {first_interval.isoformat()}")
    print(f"Facilities at first interval: {len(first_facilities)}")
    print(f"Example facility codes: {', '.join(first_facilities[:5])}")
    print(f"Repeated facility-and-interval keys: {len(duplicates)}")

    for code, timestamp in duplicates[:3]:
        count = key_counts[(code, timestamp)]
        print(f"  {code} | {timestamp.isoformat()} | {count} readings")


if __name__ == "__main__":
    main()
