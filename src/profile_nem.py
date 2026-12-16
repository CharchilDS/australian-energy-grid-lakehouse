import csv
import io
from collections import Counter
from datetime import datetime, timedelta
from urllib.request import urlopen

REGION = "VIC1"
URL = (
    "https://www.nemweb.com.au/Reports/CURRENT/WebData/NEM/PRICEANDDEMAND/"
    "PRICE_AND_DEMAND_202411_VIC1.CSV"
)
MONTH_START = datetime(2024, 11, 1)
NEXT_MONTH_START = datetime(2024, 12, 1)
INTERVAL = timedelta(minutes=5)


def main():
    with urlopen(URL, timeout=60) as response:
        csv_text = response.read().decode("utf-8-sig")

    reader = csv.DictReader(io.StringIO(csv_text))
    required_columns = {"REGION", "SETTLEMENTDATE"}
    missing_columns = required_columns.difference(reader.fieldnames or [])
    if missing_columns:
        raise ValueError(f"Missing CSV columns: {', '.join(sorted(missing_columns))}")

    counts = Counter()
    row_count = 0
    for row in reader:
        row_count += 1
        if row["REGION"] != REGION:
            raise ValueError(f"CSV line {reader.line_num}: unexpected region {row['REGION']!r}")
        timestamp = datetime.strptime(row["SETTLEMENTDATE"], "%Y/%m/%d %H:%M:%S")
        counts[timestamp] += 1

    # Test the interval-ending convention: 00:05 on Nov 1 through 00:00 on Dec 1.
    interval_count = (NEXT_MONTH_START - MONTH_START) // INTERVAL
    expected = {MONTH_START + i * INTERVAL for i in range(1, interval_count + 1)}
    observed = set(counts)

    missing = sorted(expected - observed)
    unexpected = sorted(observed - expected)
    duplicates = sorted(ts for ts, count in counts.items() if count > 1)

    print(f"Region: {REGION}")
    print(f"Rows read: {row_count}")
    print(f"Expected five-minute intervals: {len(expected)}")
    print(f"Distinct timestamps: {len(observed)}")

    for label, timestamps in [
        ("Missing timestamps", missing),
        ("Unexpected timestamps", unexpected),
        ("Duplicated timestamps", duplicates),
    ]:
        print(f"{label}: {len(timestamps)}")
        for timestamp in timestamps[:3]:
            print(f"  {timestamp} | rows found: {counts[timestamp]}")

    if missing or unexpected or duplicates:
        raise SystemExit("CHECK: Review the timestamp differences above.")
    print("PASS: Every expected VIC1 interval appears exactly once.")


if __name__ == "__main__":
    main()
