"""Gate the two January refreshes without Azure credentials or dependencies."""
import os
import sys
from datetime import date, datetime, timedelta, timezone

PERTH = timezone(timedelta(hours=8))
SLOTS = {date(2027, 1, 3), date(2027, 1, 10)}
CUTOFF = date(2027, 1, 15)


def policy(event, attempt, manual, now):
    if event == "workflow_dispatch":
        if manual == "preview" or (manual == "apply" and attempt == "1"):
            return manual, ""
        raise ValueError("Invalid manual mode or repeat Apply attempt")
    if event != "schedule" or now.tzinfo is None:
        raise ValueError("Unknown trigger or missing timezone")
    local = now.astimezone(PERTH)
    day = local.date()
    if day >= CUTOFF or day not in SLOTS or local.hour < 14 or attempt != "1":
        return "skip", ""
    return "apply", day.isoformat()


def verify(env, mode, now):
    expected = policy(env["GITHUB_EVENT_NAME"], env["GITHUB_RUN_ATTEMPT"], mode, now)
    if expected[0] == "skip" or expected != (mode, env.get("SCHEDULE_SLOT", "")):
        raise ValueError("Refresh outside approved date, mode or attempt")


if __name__ == "__main__":
    now = datetime.now(timezone.utc)
    env = os.environ
    if sys.argv[1:] == ["--verify"]:
        verify(env, env["REFRESH_MODE"], now)
    else:
        mode, slot = policy(env["GITHUB_EVENT_NAME"], env["GITHUB_RUN_ATTEMPT"],
                            env.get("MANUAL_MODE", ""), now)
        print(f"Refresh mode: {mode}, scheduled date: {slot or 'none'}")
        with open(env["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
            print(f"mode={mode}\nslot={slot}", file=output)
