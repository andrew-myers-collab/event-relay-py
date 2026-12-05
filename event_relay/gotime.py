"""Duration and timestamp text in the formats of the original (Go style).

Durations are integer nanoseconds. This keeps backoff arithmetic exact.
"""
import re
from datetime import datetime, timedelta, timezone

NS = 1
US = 1_000
MS = 1_000_000
SECOND = 1_000_000_000
MINUTE = 60 * SECOND
HOUR = 60 * MINUTE

_UNITS = {"ns": NS, "us": US, "\u00b5s": US, "\u03bcs": US, "ms": MS, "s": SECOND, "m": MINUTE, "h": HOUR}
_PART = re.compile(r"([0-9]*)(?:\.([0-9]*))?([^0-9.]*)")


def parse_duration(text):
    """Read a duration such as "250ms" or "1h30m". Raise ValueError when bad."""
    orig = text
    sign = 1
    if text[:1] in ("-", "+"):
        sign = -1 if text[0] == "-" else 1
        text = text[1:]
    if text == "0":
        return 0
    if text == "":
        raise ValueError('time: invalid duration "%s"' % orig)
    total = 0
    while text:
        m = _PART.match(text)
        whole, frac, unit = m.group(1), m.group(2), m.group(3)
        if m.end() == 0 or (whole == "" and not frac):
            raise ValueError('time: invalid duration "%s"' % orig)
        if unit == "":
            raise ValueError('time: missing unit in duration "%s"' % orig)
        if unit not in _UNITS:
            raise ValueError('time: unknown unit "%s" in duration "%s"' % (unit, orig))
        scale = _UNITS[unit]
        total += int(whole or "0") * scale
        if frac:
            total += int(frac) * scale // 10 ** len(frac)
        text = text[m.end():]
    return sign * total


def _fraction(value, unit):
    """Format value/unit with trailing zeros removed."""
    whole, rest = divmod(value, unit)
    if rest == 0:
        return str(whole)
    digits = str(rest).rjust(len(str(unit)) - 1, "0").rstrip("0")
    return "%d.%s" % (whole, digits)


def format_duration(d):
    """Write a duration like Go: 0s, 1.5s, 250ms, 1m30s, 2h0m0s."""
    if d == 0:
        return "0s"
    sign = "-" if d < 0 else ""
    u = abs(d)
    if u < SECOND:
        if u < US:
            return "%s%dns" % (sign, u)
        if u < MS:
            return sign + _fraction(u, US) + "\u00b5s"
        return sign + _fraction(u, MS) + "ms"
    secs = _fraction(u % MINUTE, SECOND) + "s"
    minutes = u // MINUTE
    if minutes == 0:
        return sign + secs
    hours, minutes = divmod(minutes, 60)
    if hours == 0:
        return "%s%dm%s" % (sign, minutes, secs)
    return "%s%dh%dm%s" % (sign, hours, minutes, secs)


def round_ms(d):
    """Round a duration to whole milliseconds, halves away from zero."""
    if d >= 0:
        return (d + MS // 2) // MS * MS
    return -((-d + MS // 2) // MS * MS)


ZERO_TIME = datetime(1, 1, 1, tzinfo=timezone.utc)


def now_utc():
    return datetime.now(timezone.utc)


def add_ns(t, ns):
    return t + timedelta(microseconds=ns // 1000)


def format_time(t):
    """RFC 3339 text with the fraction trimmed, as the original writes it."""
    text = "%04d-%02d-%02dT%02d:%02d:%02d" % (t.year, t.month, t.day, t.hour, t.minute, t.second)
    if t.microsecond:
        text += ("." + "%06d" % t.microsecond).rstrip("0")
    return text + "Z"


_TIME = re.compile(r"(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.(\d+))?(Z|[+-]\d\d:\d\d)\Z")


def parse_time(text):
    m = _TIME.match(text)
    if not m:
        raise ValueError("bad time %r" % text)
    y, mo, d, h, mi, s = (int(m.group(i)) for i in range(1, 7))
    us = int((m.group(7) or "0")[:6].ljust(6, "0"))
    t = datetime(y, mo, d, h, mi, s, us, tzinfo=timezone.utc)
    zone = m.group(8)
    if zone != "Z":
        off = timedelta(hours=int(zone[1:3]), minutes=int(zone[4:6]))
        t = t - off if zone[0] == "+" else t + off
    return t
