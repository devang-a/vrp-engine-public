"""IST nanosecond timestamp conversions and real-time wall-clock abstraction."""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30), name="IST")
NS_PER_MS = 1_000_000
NS_PER_SEC = 1_000_000_000
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)


def ist_datetime_to_ns(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=IST)
    delta = dt.astimezone(timezone.utc) - _EPOCH_UTC
    return (delta.days * 86_400 + delta.seconds) * NS_PER_SEC + delta.microseconds * 1_000


def parse_ist_iso_to_ns(iso_str: str) -> int:
    dt = datetime.fromisoformat(iso_str)
    return ist_datetime_to_ns(dt)


def ns_to_ist_dt(ts_ns: int) -> datetime:
    sec, rem_ns = divmod(ts_ns, NS_PER_SEC)
    return (_EPOCH_UTC + timedelta(seconds=sec, microseconds=rem_ns // 1_000)).astimezone(IST)


def ns_to_ist_hms(ts_ns: int) -> str:
    return ns_to_ist_dt(ts_ns).strftime("%H:%M:%S")


def ns_to_ist_date(ts_ns: int) -> str:
    return ns_to_ist_dt(ts_ns).strftime("%Y-%m-%d")


class Clock:
    """Base clock interface."""

    def now_ns(self) -> int:
        raise NotImplementedError

    def now_ist(self) -> datetime:
        return ns_to_ist_dt(self.now_ns())

    def hms_ist(self) -> str:
        return ns_to_ist_hms(self.now_ns())

    def date_ist(self) -> str:
        return ns_to_ist_date(self.now_ns())


class LiveISTClock(Clock):
    """Wall-clock time in nanosecond resolution (IST helpers)."""

    def now_ns(self) -> int:
        return time.time_ns()
