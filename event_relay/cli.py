"""Command line: `relay` runs the service, `demo` runs the demo.

Exit codes: 0 = ok, 1 = a run failed (bad config, failed demo check), 2 = usage error.
"""
import argparse
import os
import signal
import sys
import threading
import time

from .api import ApiServer
from .config import Target, load_config
from .gotime import MS, SECOND, parse_duration
from .relay import Config, Relay


def _duration(text):
    try:
        return parse_duration(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None


def _target(text):
    name, sep, url = text.partition("=")
    if not sep:
        raise argparse.ArgumentTypeError("use name=url")
    return Target(name=name, url=url)


def build_parser():
    p = argparse.ArgumentParser(prog="event_relay", allow_abbrev=False,
                                description="Integration event relay: durable queue, retries, dead letters, replay.")
    sub = p.add_subparsers(dest="command", required=True)

    r = sub.add_parser("relay", allow_abbrev=False, help="run the relay as an HTTP service")
    r.add_argument("--addr", "-addr", default=":8080", help="listen address (default :8080)")
    r.add_argument("--data", "-data", default="data", help="queue directory (default data)")
    r.add_argument("--workers", "-workers", type=int, default=4, help="parallel deliveries (default 4)")
    r.add_argument("--max-attempts", "-max-attempts", type=int, default=8, help="attempts before dead letter (default 8)")
    r.add_argument("--base-backoff", "-base-backoff", type=_duration, default=500 * MS, help="first retry delay (default 500ms)")
    r.add_argument("--max-backoff", "-max-backoff", type=_duration, default=30 * SECOND, help="retry delay cap (default 30s)")
    r.add_argument("--timeout", "-timeout", type=_duration, default=10 * SECOND, help="per-request timeout (default 10s)")
    r.add_argument("--grace", "-grace", type=_duration, default=15 * SECOND, help="shutdown grace period (default 15s)")
    r.add_argument("--target", "-target", type=_target, action="append", default=[],
                   help="delivery target as name=url (repeat for more)")
    r.add_argument("--config", "-config", default="", help="JSON file with targets and their settings (adds to --target)")
    r.add_argument("--seen-ttl", "-seen-ttl", type=_duration, default=0,
                   help="remove seen markers older than this, such as 168h (0 = keep forever)")
    r.add_argument("--admin-token", "-admin-token", default="",
                   help="bearer token for /admin/*, /dead and /dead/* (or env RELAY_ADMIN_TOKEN)")
    r.add_argument("--ingest-token", "-ingest-token", default="",
                   help="bearer token for POST /events (or env RELAY_INGEST_TOKEN)")

    d = sub.add_parser("demo", allow_abbrev=False, help="run the demo with flaky fake receivers")
    d.add_argument("--fail-rate", "-fail-rate", type=float, default=0.4,
                   help="share of requests the fake receiver fails with 503 (default 0.4)")
    d.add_argument("--seed", "-seed", type=int, default=7, help="seed for the fake receiver's failures (default 7)")
    return p


def _log(line):
    sys.stderr.write("relay %s %s\n" % (time.strftime("%Y/%m/%d %H:%M:%S"), line))
    sys.stderr.flush()


def _split_addr(addr):
    host, _, port = addr.rpartition(":")
    if not port.isdigit():
        raise ValueError("bad listen address %r (use host:port or :port)" % addr)
    return host, int(port)


def run_relay(args):
    admin = args.admin_token or os.environ.get("RELAY_ADMIN_TOKEN", "")
    ingest = args.ingest_token or os.environ.get("RELAY_INGEST_TOKEN", "")
    targets, type_field = list(args.target), ""
    try:
        if args.config:
            from_file = load_config(args.config)
            _log("loaded %d target(s) from %s" % (len(from_file.targets), args.config))
            targets = from_file.targets + targets
            type_field = from_file.event_type_field
        relay = Relay(Config(
            data_dir=args.data, targets=targets, workers=args.workers, max_attempts=args.max_attempts,
            base_backoff=args.base_backoff, max_backoff=args.max_backoff, timeout=args.timeout, logger=_log,
            seen_ttl=args.seen_ttl, admin_token=admin, ingest_token=ingest, event_type_field=type_field))
        host, port = _split_addr(args.addr)
        s = relay.snapshot()
        _log("recovered %d pending, %d dead jobs from %s" % (s.pending, s.dead, args.data))
        relay.start()
        api = ApiServer(relay, host, port)
    except (OSError, ValueError) as e:
        _log(str(e))
        return 1
    api.start()
    _log("listening on %s" % args.addr)

    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
    while not stop.wait(0.2):
        pass
    # Stop intake first, then let the workers finish.
    _log("shutting down")
    api.stop()
    try:
        relay.shutdown(args.grace / SECOND)
    except TimeoutError as e:
        _log("grace period ended; open jobs stay queued: %s" % e)
    _log("stopped")
    return 0


def run_demo(args):
    from . import demo
    try:
        demo.run(args.fail_rate, args.seed)
    except (demo.DemoError, OSError, ValueError) as e:
        sys.stderr.write("demo failed: %s\n" % e)
        return 1
    return 0


def main(argv=None):
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass
    args = build_parser().parse_args(argv)
    return run_relay(args) if args.command == "relay" else run_demo(args)
