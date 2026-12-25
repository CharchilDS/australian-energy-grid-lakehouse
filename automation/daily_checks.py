# SWIS trading days begin at 08:00 AWST, midnight UTC.
from datetime import datetime, time, timezone

day_start = datetime.combine(end, time.min, tzinfo=timezone.utc)
day_end = day_start + timedelta(days=1)
last_prices = prices.filter((F.col(key) >= day_start) & (F.col(key) < day_end))
price_slots = last_prices.select(key).distinct().count()
require(0 < price_slots <= 288, f"No usable WEM price coverage for {end}")
# Full-history integrity checks above still cover rows held back from publication.
report["full_silver_rows"] = {name: report[name] for name in tables}
for name, frame in zip(tables, frames):
    predicate = (F.col("interval_date") <= F.lit(end) if name == "nem_price_demand"
                 else F.col(key) < F.lit(day_end))
    report[name] = frame.filter(predicate).count()
require(report["nem_price_demand"] == expected * 4, "Unexpected NEM publication count")
require(report["wem_operational_demand"] == expected, "Unexpected WEM demand publication count")
report.update(through_date=end.isoformat(), final_day_price_slots=price_slots)
dbutils.notebook.exit(json.dumps(report))
