import csv
import io
import json
from collections import Counter
from datetime import datetime, timedelta
from urllib.request import urlopen
from zipfile import ZipFile

SCADA_URL = (
    "https://data.wa.aemo.com.au/public/market-data/wemde/"
    "facilityScada/previous/FacilityScada_20241101.zip"
)
PRICE_URL = (
    "https://data.wa.aemo.com.au/public/public-data/datafiles/"
    "market-clearing-prices-csv/MarketClearingPrices-2024.csv"
)


def main():
    with urlopen(SCADA_URL, timeout=60) as response:
        archive_bytes = response.read()

    with ZipFile(io.BytesIO(archive_bytes)) as archive:
        with archive.open("SCADA_2024-11-01.json") as source:
            readings = json.load(source)["data"]["facilityScadaDispatchIntervals"]

    labels = set()
    for reading in readings:
        timestamp = datetime.fromisoformat(reading["dispatchInterval"])
        if timestamp.utcoffset() != timedelta(hours=8):
            raise ValueError(f"Unexpected SCADA timestamp offset: {timestamp}")
        # Compare printed clock labels only. The price CSV omits the offset.
        labels.add(timestamp.strftime("%d/%m/%Y %H:%M:%S"))

    if not labels:
        raise ValueError("The SCADA file contains no interval labels.")

    match_counts = Counter()
    blank_prices = set()

    with urlopen(PRICE_URL, timeout=60) as response:
        with io.TextIOWrapper(response, encoding="utf-8-sig", newline="") as stream:
            for row in csv.DictReader(stream):
                label = row["Dispatch Interval"].strip()
                if label in labels:
                    match_counts[label] += 1
                    if not row["Energy Clearing Price"].strip():
                        blank_prices.add(label)

    missing = sorted(label for label in labels if match_counts[label] == 0)
    duplicates = sorted(label for label in labels if match_counts[label] > 1)
    matched_once = sum(match_counts[label] == 1 for label in labels)

    print(f"Distinct SCADA interval labels: {len(labels)}")
    print(f"Labels with exactly one price row: {matched_once}")
    print(f"Labels missing a price row: {len(missing)}")
    print(f"Labels with duplicate price rows: {len(duplicates)}")
    print(f"Labels with a blank energy price: {len(blank_prices)}")

    for issue, examples in [
        ("Missing", missing),
        ("Duplicate", duplicates),
        ("Blank price", sorted(blank_prices)),
    ]:
        for label in examples[:3]:
            print(f"  {issue}: {label}")


if __name__ == "__main__":
    main()
