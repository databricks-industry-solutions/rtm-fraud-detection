"""Daily range partitions of the Sawtooth online tables in the Lakebase online store.

A Sawtooth online table is a Postgres table partitioned by day, one child per day named <parent>_pYYYYMMDD. Feature
Store's nightly batch job adds the next days' children, but it fails while the online store is disabled (the console's
auto-off disables it between demos), and a row for a day with no child cannot be written. The guard job
(ops/ensure_sawtooth_partitions) keeps the next days in place on its own. Pure functions, so tests run without
Postgres.
"""
from __future__ import annotations

import datetime as dt
import re

_DAY = re.compile(r"_p(\d{8})$")


def partition_name(parent: str, day: dt.date) -> str:
    return f"{parent}_p{day:%Y%m%d}"


def day_of(child: str, parent: str) -> dt.date | None:
    """The day of a daily child of `parent`, or None if `child` is not one (e.g. a DEFAULT partition)."""
    if not child.startswith(parent):
        return None
    m = _DAY.search(child)
    return dt.datetime.strptime(m.group(1), "%Y%m%d").date() if m else None


def is_daily(parent: str, children: list[str]) -> bool:
    """True if `parent` is split into daily children (Sawtooth); batch tables have one DEFAULT partition."""
    return any(day_of(c, parent) for c in children)


def missing_days(parent: str, children: list[str], today: dt.date, days_ahead: int) -> list[dt.date]:
    """Days from yesterday through today + days_ahead that have no child yet (yesterday covers late events)."""
    have = {d for d in (day_of(c, parent) for c in children) if d}
    want = [today + dt.timedelta(days=i) for i in range(-1, days_ahead + 1)]
    return [d for d in want if d not in have]


def create_sql(schema: str, parent: str, day: dt.date) -> str:
    nxt = day + dt.timedelta(days=1)
    return (f'CREATE TABLE IF NOT EXISTS "{schema}"."{partition_name(parent, day)}" PARTITION OF "{schema}"."{parent}" '
            f"FOR VALUES FROM ('{day.isoformat()}') TO ('{nxt.isoformat()}')")


def latest_child(parent: str, children: list[str]) -> str | None:
    """The newest daily child, whose grants new children copy."""
    dated = sorted((d, c) for c in children if (d := day_of(c, parent)))
    return dated[-1][1] if dated else None
