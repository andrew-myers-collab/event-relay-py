"""Targets, the JSON config file, and the routing rules."""
import json
import os
import re
from dataclasses import dataclass, field

from .gotime import SECOND, parse_duration

DEFAULT_BREAKER_COOLDOWN = 30 * SECOND
DEFAULT_EVENT_TYPE_FIELD = "event_type"

TARGET_NAME = re.compile(r"[A-Za-z0-9_-]{1,64}")
EVENT_PATTERN = re.compile(r"\*|[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*(\.\*)?")


class ConfigError(ValueError):
    """The config file or a target setting is not valid."""


@dataclass
class Target:
    """A named HTTP endpoint. Only name and url are required."""
    name: str
    url: str
    secret: str = ""            # turns on HMAC-SHA256 signing
    secret_env: str = ""        # name of an environment variable that holds the secret
    event_types: list = field(default_factory=list)  # "a.b", "a.*" or "*"; empty = all
    max_concurrent: int = 0     # 0 = no cap
    rate_per_sec: float = 0.0   # 0 = no cap
    burst: int = 0              # default: rate_per_sec rounded up
    breaker_failures: int = 0   # 0 = breaker off
    breaker_cooldown: int = 0   # nanoseconds; 0 = default 30s
    timeout: int = 0            # nanoseconds; 0 = global value
    max_attempts: int = 0       # 0 = global value


@dataclass
class FileConfig:
    event_type_field: str = ""
    targets: list = field(default_factory=list)


def _int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def _num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _text(v):
    return isinstance(v, str)


def _duration(v):
    if not isinstance(v, str):
        raise ValueError('duration must be a string such as "30s"')
    return parse_duration(v)


# JSON field -> (attribute, type check, converter, type name for the error text)
_TARGET_FIELDS = {
    "name": ("name", _text, None, "string"),
    "url": ("url", _text, None, "string"),
    "secret": ("secret", _text, None, "string"),
    "secret_env": ("secret_env", _text, None, "string"),
    "event_types": ("event_types", lambda v: isinstance(v, list) and all(_text(x) for x in v), None, "array of strings"),
    "max_concurrent": ("max_concurrent", _int, None, "integer"),
    "rate_per_sec": ("rate_per_sec", _num, float, "number"),
    "burst": ("burst", _int, None, "integer"),
    "breaker_failures": ("breaker_failures", _int, None, "integer"),
    "breaker_cooldown": ("breaker_cooldown", lambda v: True, _duration, "duration"),
    "timeout": ("timeout", lambda v: True, _duration, "duration"),
    "max_attempts": ("max_attempts", _int, None, "integer"),
}


def _fold(obj, allowed, where):
    """Map each key of obj to its canonical name. An unknown key is an error."""
    out = {}
    for key, value in obj.items():
        name = key.lower()
        if name not in allowed:
            raise ConfigError('json: unknown field "%s"' % key)
        out[name] = value
    return out


def _target_from_json(obj, index):
    if not isinstance(obj, dict):
        raise ConfigError("targets[%d]: must be an object" % index)
    t = Target(name="", url="")
    for name, value in _fold(obj, _TARGET_FIELDS, "target").items():
        if value is None:
            continue
        attr, check, convert, type_name = _TARGET_FIELDS[name]
        try:
            if not check(value):
                raise ConfigError("json: cannot use value of field targets[%d].%s as %s" % (index, name, type_name))
            setattr(t, attr, convert(value) if convert else value)
        except ValueError as e:
            if isinstance(e, ConfigError):
                raise
            raise ConfigError(str(e)) from None
    return t


def _reject_constant(name):
    raise ValueError("invalid JSON number %s" % name)


def load_config(path):
    """Read a config file: {"event_type_field": "...", "targets": [...]}.

    An unknown field is an error, so a typo cannot turn a limit off.
    A missing file raises OSError. Other problems raise ConfigError.
    """
    with open(path, encoding="utf-8", newline="") as f:
        text = f.read()
    try:
        decoder = json.JSONDecoder(parse_constant=_reject_constant)
        start = len(text) - len(text.lstrip(" \t\r\n"))
        obj, end = decoder.raw_decode(text, start)
        if text[end:].strip(" \t\r\n"):
            raise ConfigError("unexpected data after the JSON object")
        if not isinstance(obj, dict):
            raise ConfigError("json: cannot use value as the config object")
        top = _fold(obj, ("event_type_field", "targets"), "config")
        cfg = FileConfig()
        etf = top.get("event_type_field")
        if etf is not None:
            if not isinstance(etf, str):
                raise ConfigError("json: field event_type_field must be a string")
            cfg.event_type_field = etf
        targets = top.get("targets")
        if targets is not None:
            if not isinstance(targets, list):
                raise ConfigError("json: field targets must be an array")
            cfg.targets = [_target_from_json(o, i) for i, o in enumerate(targets)]
        for t in cfg.targets:
            resolve_secret(t)
    except (ValueError, ConfigError) as e:
        raise ConfigError("%s: %s" % (path, e)) from None
    return cfg


def load_targets(path):
    """Read the targets of a config file."""
    return load_config(path).targets


def resolve_secret(t):
    """Read the secret of a target from the variable that secret_env names.

    Error texts name the variable, never the value.
    """
    if not t.secret_env:
        return
    if t.secret:
        raise ConfigError("target %s: set secret or secret_env, not both" % t.name)
    value = os.environ.get(t.secret_env, "")
    if not value:
        raise ConfigError("target %s: environment variable %s is not set or is empty" % (t.name, t.secret_env))
    t.secret = value


def validate_target(t):
    """Check the optional settings of a target. Raise ConfigError when one is bad."""
    for p in t.event_types:
        if not EVENT_PATTERN.fullmatch(p):
            raise ConfigError('target %s: bad event type pattern "%s" (use a.b, a.* or *)' % (t.name, p))
    if t.max_concurrent < 0:
        raise ConfigError("target %s: max_concurrent must not be negative" % t.name)
    if t.rate_per_sec < 0 or t.burst < 0:
        raise ConfigError("target %s: rate_per_sec and burst must not be negative" % t.name)
    if t.burst > 0 and t.rate_per_sec == 0:
        raise ConfigError("target %s: burst needs rate_per_sec" % t.name)
    if t.breaker_failures < 0 or t.breaker_cooldown < 0:
        raise ConfigError("target %s: breaker settings must not be negative" % t.name)
    if t.breaker_cooldown > 0 and t.breaker_failures == 0:
        raise ConfigError("target %s: breaker_cooldown needs breaker_failures" % t.name)
    if t.timeout < 0:
        raise ConfigError("target %s: timeout must not be negative" % t.name)
    if t.max_attempts < 0:
        raise ConfigError("target %s: max_attempts must not be negative" % t.name)


def match_event(rules, event_type):
    """Report whether an event type passes the routing rules of a target.

    No rules means every event. A rule is an exact type, a prefix such as
    "shipment.*", or "*".
    """
    if not rules:
        return True
    for p in rules:
        if p == "*" or p == event_type:
            return True
        if p.endswith(".*") and event_type.startswith(p[:-1]):
            return True
    return False


def _loads(payload):
    """Parse JSON bytes. Return None when the text is not valid JSON."""
    try:
        return json.loads(payload, parse_constant=_reject_constant)
    except ValueError:
        return None


def event_type_of(payload):
    """Return the event_type string of a payload, or "" when there is none.

    Like the original, key matching ignores case.
    """
    obj = _loads(payload)
    if not isinstance(obj, dict):
        return ""
    found = ""
    for key, value in obj.items():
        if key.lower() == DEFAULT_EVENT_TYPE_FIELD and isinstance(value, str):
            found = value
    return found


def event_type_at(payload, path):
    """Return the string at a dotted path such as "meta.type", or "".

    "" means: a step is not an object, a key is missing, or the value is not a string.
    """
    if path in ("", DEFAULT_EVENT_TYPE_FIELD):
        return event_type_of(payload)
    cur = _loads(payload)
    for key in path.split("."):
        if not isinstance(cur, dict) or key not in cur:
            return ""
        cur = cur[key]
    return cur if isinstance(cur, str) else ""
