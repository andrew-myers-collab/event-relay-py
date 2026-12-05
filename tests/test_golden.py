"""Compare the port with the golden files in golden/ (see golden/README.md)."""
import json
import os
import tempfile
import time
import unittest
from pathlib import Path

from event_relay import sign
from event_relay.api import ApiServer
from event_relay.config import Target, load_targets
from event_relay.flaky import Receiver
from event_relay.gotime import MS, SECOND, now_utc
from event_relay.metrics import Histogram
from event_relay.relay import Config, Relay, backoff, event_id, parse_retry_after
from event_relay.store import PENDING, Job
from tests.helpers import call, jcall, wait_for

GOLDEN = Path(__file__).resolve().parent.parent / "golden"


def load(name):
    return json.loads((GOLDEN / name).read_text(encoding="utf-8"))


def body_of(event):
    return json.dumps(event, sort_keys=True, separators=(",", ":"))


def idle(test, relay):
    wait_for(test, "queue to drain", lambda: relay.snapshot().pending == 0, 60)


def metric_values(text):
    out = {}
    for line in text.splitlines():
        if line and not line.startswith("#"):
            name, _, value = line.rpartition(" ")
            out[name] = int(float(value))
    return out


class GoldenCase1(unittest.TestCase):
    def test_retry_dead_letter_replay(self):
        g = load("case1_retry_dead_replay.json")
        inp, want = g["input"], g["expected"]
        recv = Receiver(inp["fail_rate"], inp["seed"])
        recv.set_reject_sku(inp["reject_sku"])
        base = recv.start()
        self.addCleanup(recv.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        relay = Relay(Config(data_dir=tmp.name, targets=[Target(name=n, url=base + "/" + n) for n in inp["targets"]],
                             workers=4, max_attempts=8, base_backoff=5 * MS, max_backoff=40 * MS, timeout=2 * SECOND))
        relay.start()
        self.addCleanup(lambda: relay.shutdown(5))
        api = ApiServer(relay).start()
        self.addCleanup(api.stop)

        events = inp["events"] + [next(e for e in inp["events"] if e["event_id"] == inp["post_again"])]
        for event, post in zip(events, want["posts"]):
            code, body = jcall("POST", api.url + "/events", body_of(event))
            self.assertEqual(event["event_id"], post["key"])
            self.assertEqual((code, body), (post["status"], post["body"]), post["key"])
        idle(self, relay)
        dead = [{"id": j.id, "idempotency_key": j.idempotency_key, "last_error": j.last_error}
                for j in relay.dead_letters()]
        self.assertEqual(dead, want["dead_after_first_drain"])

        recv.set_reject_sku("")
        code, body = jcall("POST", api.url + "/dead/replay")
        self.assertEqual({"status": code, "body": body}, want["replay"])
        idle(self, relay)
        metrics = metric_values(call("GET", api.url + "/metrics")[2])
        for name, value in want["metrics"].items():
            self.assertEqual(metrics[name], value, name)
        st = recv.stats()
        self.assertEqual({"unique": st.unique, "duplicates": st.duplicates, "rejects": st.rejects}, want["receiver"])


class GoldenCase2(unittest.TestCase):
    def test_routing_breaker_admin(self):
        g = load("case2_routing_breaker_admin.json")
        inp, want = g["input"], g["expected"]
        recv_a = Receiver(0, 1)
        recv_a.set_reject_sku(inp["reject_sku"])
        recv_a.set_secret(inp["signed_path"], inp["signature_secret"])
        url_a = recv_a.start()
        recv_b = Receiver(0, 2)
        recv_b.set_down(True)
        url_b = recv_b.start()
        self.addCleanup(recv_a.stop)
        self.addCleanup(recv_b.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        text = json.dumps(inp["config"]).replace("http://RECEIVER-A", url_a).replace("http://RECEIVER-B", url_b)
        cfg = os.path.join(tmp.name, "targets.json")
        Path(cfg).write_text(text, encoding="utf-8")
        targets = load_targets(cfg)
        lines = [{"name": t.name, "types": t.event_types, "signed": t.secret != "", "max_concurrent": t.max_concurrent,
                  "rate": t.rate_per_sec, "breaker_after": t.breaker_failures} for t in targets]
        self.assertEqual(lines, want["config_lines"])

        relay = Relay(Config(data_dir=os.path.join(tmp.name, "queue"), targets=targets, workers=4, max_attempts=8,
                             base_backoff=50 * MS, max_backoff=400 * MS, timeout=2 * SECOND))
        relay.start()
        self.addCleanup(lambda: relay.shutdown(5))
        api = ApiServer(relay).start()
        self.addCleanup(api.stop)

        routing = []
        for e in inp["events"]:
            code, body = jcall("POST", api.url + "/events", body_of(e))
            routing.append({"key": e["event_id"], "event_type": e["event_type"], "status": code, "routed": body["targets"]})
        self.assertEqual(routing, want["routing"])

        wait_for(self, "legacy breaker open", lambda: relay.target_status()[2].breaker == "open")
        at_open = recv_b.stats().attempts
        time.sleep(0.1)
        self.assertEqual(recv_b.stats().attempts - at_open, want["breaker_open_calls_in_next_100ms"])

        pending = jcall("GET", api.url + "/admin/events?state=pending&target=legacy")[1]
        self.assertEqual(pending["total"], want["pending_legacy_total"])
        self.assertEqual([e["id"] for e in pending["events"]], want["pending_legacy_ids"])
        first = want["inspect_first"]
        one = jcall("GET", api.url + "/admin/events/" + first["id"])[1]["events"]
        self.assertEqual(len(one), 1)
        self.assertEqual({"id": one[0]["id"], "state": one[0]["state"], "payload": one[0]["payload"]},
                         {"id": first["id"], "state": first["state"], "payload": first["payload"]})

        recv_b.set_down(False)
        idle(self, relay)
        dead = jcall("GET", api.url + "/admin/events?state=dead")[1]
        self.assertEqual(dead["total"], want["dead_total"])
        self.assertEqual([{"id": e["id"], "last_error": e["last_error"]} for e in dead["events"]], want["dead"])
        statuses = jcall("GET", api.url + "/admin/targets")[1]
        self.assertEqual([{k: s[k] for k in ("name", "breaker", "in_flight")} for s in statuses],
                         [{k: t[k] for k in ("name", "breaker", "in_flight")} for t in want["targets"]])
        for s, t in zip(statuses, want["targets"]):
            self.assertGreaterEqual(s["breaker_opens"], t["breaker_opens_min"], s["name"])
        metrics = call("GET", api.url + "/metrics")[2].splitlines()
        for line in want["metrics_lines"]:
            self.assertIn(line, metrics)
        inf = 'relay_delivery_latency_seconds_bucket{target="wms",le="+Inf"} %d' % want["wms_latency_inf_bucket"]
        self.assertIn(inf, metrics)  # the finer buckets depend on how fast the receiver answers
        a, b = recv_a.stats(), recv_b.stats()
        self.assertEqual((a.unique, a.bad_signatures), (want["receiver_a"]["unique"], want["receiver_a"]["bad_signatures"]))
        self.assertGreater(a.verified, 0)
        self.assertEqual(b.unique, want["receiver_b"]["unique"])


class GoldenCase3(unittest.TestCase):
    def setUp(self):
        self.g = load("case3_known_answers.json")

    def test_signature_known_answer(self):
        s = self.g["sign"]
        self.assertEqual(sign.sign(s["secret"], s["timestamp"], s["body"].encode()), s["signature"])

    def test_histogram(self):
        h = Histogram()
        for ms in self.g["histogram"]["observed_ms"]:
            h.observe(ms * MS)
        cum, total = h.snapshot()
        self.assertEqual(cum, self.g["histogram"]["cumulative"])
        self.assertAlmostEqual(total, self.g["histogram"]["sum_seconds"], places=9)
        lines = h.series("relay_x", "wms").splitlines()
        for line in self.g["histogram"]["lines"]:
            self.assertIn(line, lines)

    def test_backoff_and_retry_after(self):
        b = self.g["backoff"]
        for c in b["cases"]:
            lo = backoff(c["attempt"], b["base_ms"] * MS, b["max_ms"] * MS, 0)
            hi = backoff(c["attempt"], b["base_ms"] * MS, b["max_ms"] * MS, 0.999999)
            self.assertEqual(lo, c["full_ms"] * MS // 2, c)
            self.assertTrue(c["full_ms"] * MS * 99 // 100 <= hi <= c["full_ms"] * MS, c)
        for text, seconds in self.g["retry_after"].items():
            self.assertEqual(parse_retry_after(text), seconds * SECOND, repr(text))

    def test_event_ids(self):
        for key, want in self.g["event_ids"].items():
            self.assertEqual(event_id(key), want, key)

    def test_orphan_warning_text(self):
        w = self.g["orphan_warning"]
        with tempfile.TemporaryDirectory() as tmp:
            names = {j["target"] for j in w["jobs"]} | set(w["configured"])
            first = Relay(Config(data_dir=tmp, targets=[Target(name=n, url="http://127.0.0.1:1/in") for n in names]))
            now = now_utc()
            for j in w["jobs"]:
                key = "DEMO-ORPH-" + j["key"]
                first.store.save_job(PENDING, Job(id=event_id(key) + "__" + j["target"], event_id=event_id(key),
                                                  idempotency_key=key, target=j["target"], payload=b'{"x":1}',
                                                  next_attempt_at=now, created_at=now))
            logs = []
            r = Relay(Config(data_dir=tmp, targets=[Target(name=n, url="http://127.0.0.1:1/in") for n in w["configured"]],
                             logger=logs.append))
            for line in w["lines"]:
                self.assertIn(line, logs)
            self.assertEqual(r.snapshot().unknown_target, w["unknown_target_gauge"])


if __name__ == "__main__":
    unittest.main()
