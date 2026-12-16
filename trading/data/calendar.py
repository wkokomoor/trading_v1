"""NYSE trading calendar helpers."""

from __future__ import annotations

import datetime as dt
from zoneinfo import ZoneInfo

import pandas as pd
import pandas_market_calendars as mcal

ET = ZoneInfo("America/New_York")


def sessions(start: dt.date, end: dt.date) -> list[dt.date]:
    """NYSE session dates in [start, end]."""
    sched = mcal.get_calendar("NYSE").schedule(start_date=start, end_date=end)
    return [d.date() for d in sched.index]


def session_close(day: dt.date) -> dt.datetime:
    """That session's closing time in ET (16:00, or 13:00 on early-close days)."""
    sched = mcal.get_calendar("NYSE").schedule(start_date=day, end_date=day)
    if sched.empty:
        raise ValueError(f"{day} is not an NYSE session")
    return sched["market_close"].iloc[0].tz_convert(ET).to_pydatetime()


def previous_session(day: dt.date) -> dt.date:
    """The NYSE session before `day`."""
    return sessions(day - dt.timedelta(days=10), day - dt.timedelta(days=1))[-1]


def last_complete_session(now: dt.datetime | None = None) -> dt.date:
    """Most recent session whose close has passed."""
    now = now or dt.datetime.now(ET)
    sched = mcal.get_calendar("NYSE").schedule(
        start_date=now.date() - dt.timedelta(days=10), end_date=now.date()
    )
    closed = sched[sched["market_close"] <= pd.Timestamp(now)]
    return closed.index[-1].date()
