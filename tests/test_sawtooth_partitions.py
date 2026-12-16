"""The Sawtooth partition guard's pure helpers (feature_views/notebooks/common/partitions.py)."""
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "feature_views" / "notebooks" / "common"))

import partitions as pt  # noqa: E402

P = "fraudstream_xlxmge"
CHILDREN = [f"{P}_p202612{d:02d}" for d in range(5, 16)]  # 12-05 .. 12-15, as found in e2 on 2026-12-16


def test_names_and_days_round_trip():
    day = dt.date(2026, 12, 16)
    assert pt.partition_name(P, day) == "fraudstream_xlxmge_p20261216"
    assert pt.day_of("fraudstream_xlxmge_p20261216", P) == day
    assert pt.day_of("partition_90224", P) is None  # a DEFAULT partition of a batch table
    assert pt.day_of("fraudstream_other_p20261216", P) is None


def test_only_daily_tables_are_guarded():
    assert pt.is_daily(P, CHILDREN)
    assert not pt.is_daily("fraudon_zp280i", ["partition_90270"])


def test_missing_days_covers_yesterday_through_the_horizon():
    today = dt.date(2026, 12, 16)
    missing = pt.missing_days(P, CHILDREN, today, days_ahead=8)
    assert missing[0] == today  # 12-15 (yesterday) exists
    assert missing[-1] == today + dt.timedelta(days=8)
    assert len(missing) == 9
    assert pt.missing_days(P, CHILDREN, dt.date(2026, 12, 10), days_ahead=3) == []


def test_create_sql_matches_feature_store_layout():
    sql = pt.create_sql("sixuan_he", P, dt.date(2026, 12, 31))
    assert sql == ('CREATE TABLE IF NOT EXISTS "sixuan_he"."fraudstream_xlxmge_p20261231" PARTITION OF '
                   '"sixuan_he"."fraudstream_xlxmge" FOR VALUES FROM (\'2026-12-31\') TO (\'2027-01-01\')')


def test_latest_child_is_the_newest_day():
    assert pt.latest_child(P, ["partition_1", *CHILDREN]) == f"{P}_p20261215"
    assert pt.latest_child(P, ["partition_1"]) is None
