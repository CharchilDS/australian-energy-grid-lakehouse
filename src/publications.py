"""Shared landing paths for the local planner and the Databricks inventory."""
from datetime import timedelta


def publications(start, end, regions, prefixes):
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    for year, month in sorted({(d.year, d.month) for d in days}):
        for region in regions:
            name = f"PRICE_AND_DEMAND_{year}{month:02}_{region}.CSV"
            yield (f"nem/{region}/{year}/{month:02}/{name}",), "nem", (region, year, month)
    for year in sorted({d.year for d in days}):
        for feed, prefix in prefixes.items():
            yield (f"wem/{feed}/{year}/{prefix}-{year}.csv",), "annual", (feed, year)
    for day in days:
        base = f"wem/facility_scada/{day:%Y/%m/%d}/"
        yield (base + f"FacilityScada_{day:%Y%m%d}.zip",
               base + f"SCADA_{day}.json"), "scada", (day,)
