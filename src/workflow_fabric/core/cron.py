"""Five-field cron expressions (UTC): minute hour day-of-month month day-of-week.

Supports `*`, lists, ranges, steps (`*/5`, `1-10/3`), month and weekday names,
and the aliases @hourly @daily @weekly @monthly @yearly. As in classic cron,
when both day-of-month and day-of-week are restricted a day matches if either
matches. Weekday 0 and 7 are Sunday.
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass

from ..errors import ValidationFailed

_ALIASES = {"@hourly": "0 * * * *", "@daily": "0 0 * * *", "@midnight": "0 0 * * *",
            "@weekly": "0 0 * * 0", "@monthly": "0 0 1 * *", "@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *"}
_MONTHS = {m: i for i, m in enumerate(["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)}
_DAYS = {d: i for i, d in enumerate(["sun", "mon", "tue", "wed", "thu", "fri", "sat"])}
_UTC = _dt.timezone.utc


@dataclass(frozen=True)
class Cron:
    minutes: frozenset[int]
    hours: frozenset[int]
    dom: frozenset[int]
    months: frozenset[int]
    dow: frozenset[int]
    dom_star: bool
    dow_star: bool
    source: str

    def day_matches(self, d: _dt.date) -> bool:
        if d.month not in self.months:
            return False
        dom_ok = d.day in self.dom
        dow_ok = ((d.weekday() + 1) % 7) in self.dow
        if self.dom_star and self.dow_star:
            return True
        if self.dom_star:
            return dow_ok
        if self.dow_star:
            return dom_ok
        return dom_ok or dow_ok

    def matches(self, t: float) -> bool:
        d = _dt.datetime.fromtimestamp(t, _UTC)
        return d.minute in self.minutes and d.hour in self.hours and self.day_matches(d.date())

    def next_after(self, t: float) -> float:
        """Smallest matching minute boundary strictly greater than `t`."""
        start = _dt.datetime.fromtimestamp(t, _UTC).replace(second=0, microsecond=0) + _dt.timedelta(minutes=1)
        day = start.date()
        for offset in range(0, 366 * 9):  # covers leap-day schedules
            d = day + _dt.timedelta(days=offset)
            if not self.day_matches(d):
                continue
            for h in sorted(self.hours):
                for m in sorted(self.minutes):
                    cand = _dt.datetime(d.year, d.month, d.day, h, m, tzinfo=_UTC)
                    if cand >= start:
                        return cand.timestamp()
        raise ValidationFailed(f"cron expression {self.source!r} never fires")


def _field(text: str, lo: int, hi: int, names: dict[str, int] | None, what: str) -> tuple[frozenset[int], bool]:
    out: set[int] = set()
    star = text == "*"
    for part in text.split(","):
        if not part:
            raise ValidationFailed(f"cron {what}: empty list element")
        step = 1
        if "/" in part:
            part, _, s = part.partition("/")
            if not s.isdigit() or int(s) < 1:
                raise ValidationFailed(f"cron {what}: bad step {s!r}")
            step = int(s)
        if part == "*":
            a, b = lo, hi
        else:
            a_s, dash, b_s = part.partition("-")
            a = _num(a_s, names, what)
            b = _num(b_s, names, what) if dash else (hi if step > 1 else a)
        if not (lo <= a <= hi and lo <= b <= hi and a <= b):
            raise ValidationFailed(f"cron {what}: {part!r} out of range {lo}-{hi}")
        out.update(range(a, b + 1, step))
    return frozenset(out), star


def _num(s: str, names: dict[str, int] | None, what: str) -> int:
    if s.isdigit():
        return int(s)
    if names and s.lower() in names:
        return names[s.lower()]
    raise ValidationFailed(f"cron {what}: bad value {s!r}")


def parse_cron(expr: str) -> Cron:
    if not isinstance(expr, str):
        raise ValidationFailed("cron expression must be a string")
    src = expr.strip()
    full = _ALIASES.get(src.lower(), src)
    parts = full.split()
    if len(parts) != 5:
        raise ValidationFailed("cron expression needs 5 fields: minute hour day-of-month month day-of-week")
    mi, _ = _field(parts[0], 0, 59, None, "minute")
    ho, _ = _field(parts[1], 0, 23, None, "hour")
    dm, dom_star = _field(parts[2], 1, 31, None, "day-of-month")
    mo, _ = _field(parts[3], 1, 12, _MONTHS, "month")
    dw, dow_star = _field(parts[4], 0, 7, _DAYS, "day-of-week")
    dw = frozenset(0 if x == 7 else x for x in dw)
    return Cron(mi, ho, dm, mo, dw, dom_star, dow_star, src)
