# SWIS trading days begin at 08:00 AWST, midnight UTC.
from datetime import datetime, time, timezone

day_start = datetime.combine(end, time.min, tzinfo=timezone.utc)
day_end = day_start + timedelta(days=1)
last_prices = prices.filter((F.col(key) >= day_start) & (F.col(key) < day_end))
price_slots = last_prices.select(key).distinct().count()
require(0 < price_slots <= 288, f"No usable WEM price coverage for {end}")
report.update(through_date=end.isoformat(), final_day_price_slots=price_slots)
dbutils.notebook.exit(json.dumps(report))
