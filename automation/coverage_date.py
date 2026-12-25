from datetime import date, datetime, timedelta, timezone


def coverage_date(value, start, now=None):
    # All tasks receive the same immutable job parameter, even across midnight.
    through = date.fromisoformat(value)
    perth = (now or datetime.now(timezone.utc)).astimezone(timezone(timedelta(hours=8)))
    latest = perth.date() - timedelta(days=1 if perth.hour >= 12 else 2)
    if value != through.isoformat() or not start <= through <= latest:
        raise ValueError(f"through_date must be YYYY-MM-DD from {start} through {latest}")
    return through
