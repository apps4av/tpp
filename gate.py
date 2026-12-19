import contextlib
import io
import os
import sys
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import cycle

# 03:00 America/New_York maps to a different UTC hour depending on DST, so the
# workflow registers two daily cron entries and this gate lets exactly one of
# them through based on the current Eastern offset. Keep these in sync with the
# `on.schedule` block of the workflows.
EDT_CRON = "0 7 * * *"  # 07:00 UTC == 03:00 EDT (summer)
EST_CRON = "0 8 * * *"  # 08:00 UTC == 03:00 EST (winter)

# One region per day so the nine builds do not run together and fill the
# GitHub Actions runner disk. FAA publishes the next d-TPP 20 days before the
# cycle starts; building from day 14 leaves a few days of slack after the last
# region.
REGIONS = ["AK", "PAC", "NW", "SW", "NC", "EC", "SC", "NE", "SE"]
BUILD_LEAD_DAYS = 14


def _parse_cycle_date(value):
    # get_version_start() returns YYYY-MM-DD in most repos and MM-DD-YYYY in
    # others, so accept either.
    for fmt in ("%Y-%m-%d", "%m-%d-%Y"):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    raise ValueError(f"Unrecognised cycle date format: {value!r}")


def next_cycle_start():
    with contextlib.redirect_stdout(io.StringIO()):
        next_cycle = cycle.get_cycle()
    return next_cycle, _parse_cycle_date(cycle.get_version_start(next_cycle))


def region_for_date(today, cycle_start):
    # Day 0 is 14 days before the cycle Thursday: AK. Each following day builds
    # the next region, so SE lands 6 days before the cycle starts.
    days_before = (cycle_start - today).days
    index = BUILD_LEAD_DAYS - days_before
    if 0 <= index < len(REGIONS):
        return REGIONS[index]
    return None


def in_rebuild_window(today, cycle_start):
    # Manual runs without force may rebuild from the first build day through
    # the day before the cycle starts.
    days_before = (cycle_start - today).days
    return 1 <= days_before <= BUILD_LEAD_DAYS


def should_run():
    event = os.environ.get("EVENT", "")
    force = os.environ.get("FORCE", "").lower() == "true"
    schedule = os.environ.get("SCHEDULE", "")
    region_env = os.environ.get("REGION", "").upper()

    now_et = datetime.now(ZoneInfo("America/New_York"))
    today = now_et.date()

    next_cycle, cycle_start = next_cycle_start()
    region = region_for_date(today, cycle_start)
    rebuild_window = in_rebuild_window(today, cycle_start)

    # Pick the cron that corresponds to the current DST state. Comparing against
    # the triggering cron (rather than the observed clock hour) keeps "exactly
    # once" behaviour even if GitHub delays the scheduled run by an hour or more.
    expected_cron = EDT_CRON if now_et.utcoffset() == timedelta(hours=-4) else EST_CRON

    print(
        f"event={event} now_et={now_et.isoformat()} "
        f"next_cycle={next_cycle} next_cycle_start={cycle_start.isoformat()} "
        f"days_before={(cycle_start - today).days} region={region!r} "
        f"workflow_region={region_env!r} rebuild_window={rebuild_window} "
        f"schedule={schedule!r} expected_cron={expected_cron!r} force={force}",
        file=sys.stderr,
    )

    if force:
        return True
    if event == "schedule":
        return (
            region is not None
            and region == region_env
            and schedule == expected_cron
        )
    # Manual dispatch without force still respects the build window but ignores
    # the time-of-day check and the one-region-per-day mapping.
    return rebuild_window


if __name__ == "__main__":
    print("run=true" if should_run() else "run=false")
