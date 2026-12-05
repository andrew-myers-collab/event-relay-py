"""One-command demo: the relay against flaky fake receivers.

Part 1 to 5: retries, one dead letter, a replay and the final metrics.
Part 6 to 13: targets from a config file, routing, signatures, limits,
circuit breaker, admin endpoints, latency histogram and dead-letter purge.
"""
import http.client
import json
import os
import sys
import tempfile
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

from .api import ApiServer
from .config import Target, load_targets
from .flaky import Receiver
from .gotime import MS, SECOND
from .relay import Config, Relay

SAMPLES = Path(__file__).resolve().parent.parent / "samples"
_print_lock = threading.Lock()


class DemoError(Exception):
    pass


def out(text=""):
    with _print_lock:
        sys.stdout.write(text + "\n")
        sys.stdout.flush()


def log_line(line):
    out("  " + line)


def compact(obj):
    """JSON text with sorted keys, like the body the original demo posts."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def request(method, url, body=""):
    """Send one request. Return (status, text)."""
    u = urlsplit(url)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=30)
    try:
        path = u.path + ("?" + u.query if u.query else "")
        conn.request(method, path, body=body.encode())
        resp = conn.getresponse()
        return resp.status, resp.read().decode().strip()
    finally:
        conn.close()


def get_json(url):
    code, text = request("GET", url)
    if code != 200:
        raise DemoError("GET %s: status %d" % (url, code))
    return json.loads(text)


def wait_for(what, cond, limit=30.0):
    deadline = time.monotonic() + limit
    while not cond():
        if time.monotonic() > deadline:
            raise DemoError("timed out waiting for %s" % what)
        time.sleep(0.01)


def wait_idle(relay):
    deadline = time.monotonic() + 60
    while relay.snapshot().pending > 0:
        if time.monotonic() > deadline:
            raise DemoError("queue did not drain in 60s")
        time.sleep(0.02)


def load_samples():
    shipments = json.loads((SAMPLES / "sample_shipments.json").read_text(encoding="utf-8"))
    targets = (SAMPLES / "demo_targets.json").read_text(encoding="utf-8")
    return shipments, targets


def run(fail_rate=0.4, seed=7):
    """Run the demo. Raise DemoError when a check fails."""
    shipments, targets_text = load_samples()
    with tempfile.TemporaryDirectory(prefix="event-relay-demo-") as tmp:
        _part_one(tmp, shipments, fail_rate, seed)
        _part_two(tmp, shipments, targets_text)


def _part_one(tmp, shipments, fail_rate, seed):
    recv = Receiver(fail_rate, seed)
    recv.set_reject_sku("DEMO-BAD-SKU")
    base = recv.start()
    relay = Relay(Config(
        data_dir=os.path.join(tmp, "one"),
        targets=_two_targets(base),
        workers=4, max_attempts=8, base_backoff=50 * MS, max_backoff=800 * MS,
        timeout=2 * SECOND, logger=log_line))
    relay.start()
    api = ApiServer(relay).start()
    try:
        out("== fake receiver fails %.0f%% of requests with 503 and rejects DEMO-BAD-SKU with 422" % (fail_rate * 100))
        out("== 1. post synthetic shipment events (the first one twice)")
        events = list(shipments) + [shipments[0]]
        for ev in events:
            code, text = request("POST", api.url + "/events", compact(ev))
            out("POST /events %-14s -> %d %s" % (ev["event_id"], code, text))

        out("== 2. relay delivers to targets wms and billing")
        wait_idle(relay)
        s = relay.snapshot()
        out("== delivered %d, retries %d, dead letters %d" % (s.delivered, s.retries, s.dead))

        out("== 3. dead-letter store")
        for j in relay.dead_letters():
            out("dead %s -> %s: %s" % (j.idempotency_key, j.target, j.last_error))

        out("== 4. fix the receiver (accept the SKU) and replay the dead letters")
        recv.set_reject_sku("")
        code, text = request("POST", api.url + "/dead/replay")
        out("POST /dead/replay -> %d %s" % (code, text))
        wait_idle(relay)

        out("== 5. /metrics")
        _, metrics = request("GET", api.url + "/metrics")
        for line in metrics.split("\n"):
            # Part 5 keeps its original metric list; later metrics are left out.
            if line.startswith(("relay_seen_pruned_total", "relay_jobs_unknown_target", "relay_dead_purged_total")):
                continue
            if line.startswith("relay_") and "_bucket" not in line:
                out(line)
        relay.shutdown(5)
    finally:
        api.stop()
        recv.stop()

    rst = recv.stats()
    want = (len(events) - 1) * 2  # unique events times two targets
    out("== receiver saw %d requests: %d outages, %d rejects, %d unique deliveries, %d duplicates" % (
        rst.attempts, rst.failures, rst.rejects, rst.unique, rst.duplicates))
    if rst.unique != want:
        raise DemoError("receiver accepted %d unique deliveries, want %d" % (rst.unique, want))
    out("== OK: all %d shipment events reached both targets; the duplicate post was dropped" % (len(events) - 1))


def _two_targets(base):
    return [Target(name="wms", url=base + "/wms"), Target(name="billing", url=base + "/billing")]


class _Filtered:
    """Pass on only the log lines that contain one of the words."""

    def __init__(self, words):
        self.words = words

    def __call__(self, line):
        if any(w in line for w in self.words):
            log_line(line)


def _part_two(tmp, shipments, targets_text):
    # Receiver A is healthy. It checks the signature on /wms and rejects one SKU.
    recv_a = Receiver(0, 1)
    recv_a.set_reject_sku("DEMO-BAD-SKU")
    recv_a.set_secret("/wms", "demo-secret-not-real")
    url_a = recv_a.start()
    # Receiver B starts down. It stands in for a slow legacy system.
    recv_b = Receiver(0, 2)
    recv_b.set_down(True)
    url_b = recv_b.start()
    relay = api = None
    try:
        text = targets_text.replace("http://RECEIVER-A", url_a).replace("http://RECEIVER-B", url_b)
        cfg_path = os.path.join(tmp, "targets.json")
        Path(cfg_path).write_text(text, encoding="utf-8")
        targets = load_targets(cfg_path)
        out("== 6. second relay, with %d targets read from a JSON config file" % len(targets))
        for t in targets:
            out("  %-8s types=[%s] signed=%s max_concurrent=%d rate=%g/s breaker_after=%d" % (
                t.name, " ".join(t.event_types), str(t.secret != "").lower(), t.max_concurrent,
                t.rate_per_sec, t.breaker_failures))
        relay = Relay(Config(
            data_dir=os.path.join(tmp, "queue"), targets=targets,
            workers=4, max_attempts=8, base_backoff=50 * MS, max_backoff=400 * MS,
            timeout=2 * SECOND, logger=_Filtered(["BREAKER", "DEAD"])))
        relay.start()
        api = ApiServer(relay).start()
        dead = _part_two_run(relay, api, recv_a, recv_b, shipments)
        relay.shutdown(5)
        _checks(recv_a, recv_b, dead)
        _purge(api.url, relay, dead["events"][0]["id"])
    finally:
        if api is not None:
            api.stop()
        recv_a.stop()
        recv_b.stop()


def _part_two_run(relay, api, recv_a, recv_b, shipments):
    out("== 7. post the six shipment events and one inventory event; routing picks the targets")
    events = list(shipments) + [{"event_id": "DEMO-INV-2001", "event_type": "inventory.adjusted",
                                 "sku": "DEMO-1001", "qty": -2}]
    want_targets = {"shipment.created": 3, "shipment.packed": 3, "shipment.shipped": 4, "inventory.adjusted": 2}
    for ev in events:
        code, text = request("POST", api.url + "/events", compact(ev))
        routed = json.loads(text)["targets"]
        out("POST /events %-14s %-18s -> %d, routed to %d target(s)" % (ev["event_id"], ev["event_type"], code, routed))
        if routed != want_targets[ev["event_type"]]:
            raise DemoError("%s was routed to %d targets, want %d" % (ev["event_id"], routed, want_targets[ev["event_type"]]))

    out("== 8. receiver B is down: the circuit breaker for target legacy opens and holds its calls")
    wait_for("the legacy breaker to open", lambda: _breaker(relay, "legacy") == "open")
    at_open = recv_b.stats().attempts
    out("legacy breaker is open after %d failed calls" % at_open)
    time.sleep(0.1)
    out("calls to legacy in the next 100ms of the 400ms cooldown: %d" % (recv_b.stats().attempts - at_open))

    out("== 9. admin endpoints: jobs for target legacy that wait for the breaker")
    lst = get_json(api.url + "/admin/events?state=pending&target=legacy")
    out("GET /admin/events?state=pending&target=legacy -> %d job(s)" % lst["total"])
    for e in lst["events"]:
        out('  pending %s attempts=%d last_error=%s' % (e["id"], e["attempts"], json.dumps(e.get("last_error", ""))))
    if not lst["events"]:
        raise DemoError("no pending legacy jobs while the breaker is open")
    first = lst["events"][0]["id"]
    one = get_json(api.url + "/admin/events/" + first)
    if len(one["events"]) != 1:
        raise DemoError("inspect returned %d jobs, want 1" % len(one["events"]))
    out("GET /admin/events/%s\n  state=%s payload=%s" % (
        first, one["events"][0]["state"], json.dumps(one["events"][0]["payload"], separators=(",", ":"), ensure_ascii=False)))

    out("== 10. receiver B recovers: the breaker sends one probe, closes, and the held jobs go out")
    recv_b.set_down(False)
    wait_idle(relay)

    out("== 11. admin endpoints: dead jobs and target status")
    dead = get_json(api.url + "/admin/events?state=dead")
    out("GET /admin/events?state=dead -> %d job(s)" % dead["total"])
    for e in dead["events"]:
        out("  dead %s: %s" % (e["id"], e["last_error"]))
    for s in get_json(api.url + "/admin/targets"):
        out("  target %-8s breaker=%-9s opens=%d in_flight=%d" % (s["name"], s["breaker"], s["breaker_opens"], s["in_flight"]))

    out("== 12. /metrics: latency histogram for target wms, and breaker lines")
    _, metrics = request("GET", api.url + "/metrics")
    for line in metrics.split("\n"):
        if line.startswith(('relay_delivery_latency_seconds_bucket{target="wms"',
                            'relay_delivery_latency_seconds_sum{target="wms"',
                            'relay_delivery_latency_seconds_count{target="wms"', "relay_breaker_")):
            out(line)
    return dead


def _breaker(relay, name):
    for s in relay.target_status():
        if s.name == name:
            return s.breaker
    return ""


def _checks(recv_a, recv_b, dead):
    a, b = recv_a.stats(), recv_b.stats()
    out("== receiver A: %d requests, %d unique deliveries, %d signed requests verified, %d bad signatures" % (
        a.attempts, a.unique, a.verified, a.bad_signatures))
    out("== receiver B: %d requests, %d outages, %d unique deliveries" % (b.attempts, b.failures, b.unique))
    # wms takes 5 (one SKU is rejected), billing 2, audit 6 (the same one is rejected).
    if a.unique != 13:
        raise DemoError("receiver A accepted %d unique deliveries, want 13" % a.unique)
    if b.unique != 7:
        raise DemoError("receiver B accepted %d unique deliveries, want 7" % b.unique)
    if a.bad_signatures != 0 or a.verified == 0:
        raise DemoError("signature check: %d verified, %d bad" % (a.verified, a.bad_signatures))
    if dead["total"] != 2:
        raise DemoError("%d dead jobs, want 2 (the rejected SKU on wms and audit)" % dead["total"])
    out("== OK: routing, signatures, limits, breaker and admin endpoints worked as expected")


def _purge(api_url, relay, first_id):
    """Part 13: delete one dead job by ID, then purge the rest by age."""
    out("== 13. dead-letter purge: delete one dead job by ID, then purge the rest by age")
    code, text = request("DELETE", api_url + "/dead/" + first_id)
    out("DELETE /dead/%s -> %d %s" % (first_id, code, text))
    body = '{"older_than":"0s"}'
    code, text = request("POST", api_url + "/dead/purge", body)
    out("POST /dead/purge %s -> %d %s" % (body, code, text))
    s = relay.snapshot()
    out("relay_dead_purged_total %d" % s.dead_purged)
    if s.dead != 0 or s.dead_purged != 2:
        raise DemoError("after purge: %d dead jobs and %d purged, want 0 and 2" % (s.dead, s.dead_purged))
    out("== OK: the dead-letter store is empty")
