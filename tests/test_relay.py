import json
import os
import tempfile
import threading
import time
import unittest

from event_relay import sign
from event_relay.gotime import HOUR, MS, SECOND
from event_relay.relay import ShuttingDown, event_id
from event_relay.store import PENDING, Store
from tests.helpers import new_relay, recorder, target, typed, wait_for


def payload(key):
    return json.dumps({"event_id": key, "sku": "DEMO-1001", "qty": 3}).encode()


class DeliveryTests(unittest.TestCase):
    def test_delivers_to_all_targets_with_headers(self):
        a, b = recorder(self), recorder(self)
        r = new_relay(self, [target("a", a.url + "/in"), target("b", b.url + "/in")])
        eid, dup = r.ingest("DEMO-1", payload("DEMO-1"))
        self.assertFalse(dup)
        wait_for(self, "two deliveries", lambda: r.snapshot().delivered == 2)
        for rec in (a, b):
            path, headers, body = rec.requests[0]
            self.assertEqual(path, "/in")
            self.assertEqual(headers["Idempotency-Key"], "DEMO-1")
            self.assertEqual(headers["X-Relay-Event-Id"], eid)
            self.assertEqual(headers["X-Relay-Attempt"], "1")
            self.assertEqual(headers["Content-Type"], "application/json")
            self.assertEqual(body, payload("DEMO-1"))
            self.assertNotIn("X-Relay-Signature", headers)
        self.assertEqual(r.snapshot().pending, 0)
        self.assertEqual(os.listdir(os.path.join(r.cfg.data_dir, PENDING)), [])

    def test_retries_with_backoff_then_succeeds(self):
        rec = recorder(self, lambda path, key, n: 503 if n < 3 else 200)
        r = new_relay(self, [target("a", rec.url)])
        r.ingest("DEMO-2", payload("DEMO-2"))
        wait_for(self, "delivery", lambda: r.snapshot().delivered == 1)
        s = r.snapshot()
        self.assertEqual((s.attempts, s.retries, s.dead), (3, 2, 0))
        self.assertEqual([h["X-Relay-Attempt"] for _, h, _ in rec.requests], ["1", "2", "3"])

    def test_deduplicates_by_idempotency_key(self):
        rec = recorder(self)
        r = new_relay(self, [target("a", rec.url)])
        first = r.ingest("DEMO-3", payload("DEMO-3"))
        second = r.ingest("DEMO-3", payload("DEMO-3"))
        self.assertEqual(first, (event_id("DEMO-3"), False))
        self.assertEqual(second, (event_id("DEMO-3"), True))
        wait_for(self, "delivery", lambda: r.snapshot().delivered == 1)
        time.sleep(0.05)
        self.assertEqual(rec.count(), 1)
        self.assertEqual((r.snapshot().received, r.snapshot().duplicates), (1, 1))

    def test_permanent_error_goes_straight_to_dead_letter(self):
        rec = recorder(self, lambda *a: 422)
        r = new_relay(self, [target("a", rec.url)])
        r.ingest("DEMO-4", payload("DEMO-4"))
        wait_for(self, "dead letter", lambda: r.snapshot().dead == 1)
        self.assertEqual(rec.count(), 1)
        job = r.dead_letters()[0]
        self.assertEqual((job.attempts, job.last_error), (1, "HTTP 422 (not retryable)"))
        self.assertEqual(r.snapshot().pending, 0)

    def test_408_and_429_are_retried(self):
        for code in (408, 429, 500):
            with self.subTest(code=code):
                rec = recorder(self, lambda path, key, n, c=code: c if n == 1 else 200)
                r = new_relay(self, [target("a", rec.url)])
                r.ingest("DEMO-5", payload("DEMO-5"))
                wait_for(self, "delivery", lambda: r.snapshot().delivered == 1)
                self.assertEqual(r.snapshot().retries, 1)

    def test_network_error_is_retried(self):
        rec = recorder(self, lambda *a: 0)  # the receiver hangs up without an answer
        r = new_relay(self, [target("a", rec.url)], max_attempts=2)
        r.ingest("DEMO-6", payload("DEMO-6"))
        wait_for(self, "dead letter after two attempts", lambda: r.snapshot().dead == 1)
        job = r.dead_letters()[0]
        self.assertEqual((job.attempts, rec.count()), (2, 2))
        self.assertNotIn("HTTP", job.last_error)

    def test_retry_exhaustion_then_replay(self):
        state = {"up": False}
        rec = recorder(self, lambda *a: 200 if state["up"] else 503)
        r = new_relay(self, [target("a", rec.url)], max_attempts=3)
        r.ingest("DEMO-7", payload("DEMO-7"))
        wait_for(self, "dead letter", lambda: r.snapshot().dead == 1)
        self.assertEqual(rec.count(), 3)
        state["up"] = True
        self.assertEqual(r.replay([]), 1)
        wait_for(self, "delivery after replay", lambda: r.snapshot().delivered == 1)
        s = r.snapshot()
        self.assertEqual((s.dead, s.replayed, s.pending), (0, 1, 0))
        self.assertEqual(rec.requests[-1][1]["X-Relay-Attempt"], "1")  # fresh attempt count

    def test_replay_by_id_moves_only_that_job(self):
        rec = recorder(self, lambda *a: 422)
        r = new_relay(self, [target("a", rec.url)])
        for k in ("DEMO-8A", "DEMO-8B"):
            r.ingest(k, payload(k))
        wait_for(self, "two dead", lambda: r.snapshot().dead == 2)
        self.assertEqual(r.replay([event_id("DEMO-8A") + "__a"]), 1)
        wait_for(self, "replayed job dead again", lambda: rec.count("DEMO-8A") == 2)
        self.assertEqual(rec.count("DEMO-8B"), 1)

    def test_per_target_attempts_override(self):
        rec = recorder(self, lambda *a: 503)
        r = new_relay(self, [target("a", rec.url, max_attempts=2)], max_attempts=6)
        r.ingest("DEMO-9", payload("DEMO-9"))
        wait_for(self, "dead letter", lambda: r.snapshot().dead == 1)
        self.assertEqual(rec.count(), 2)
        st = r.target_status()[0]
        self.assertEqual((st.max_attempts, st.timeout), (2, 2 * SECOND))

    def test_retry_after_makes_the_wait_longer(self):
        rec = recorder(self, lambda *a: (503, {"Retry-After": "5"}))
        r = new_relay(self, [target("a", rec.url)], start=False, base_backoff=100 * MS, max_backoff=HOUR,
                      jitter=lambda: 0)
        r.ingest("DEMO-RA", payload("DEMO-RA"))
        (job,) = r._due()
        before = time.time()
        r._deliver(job)
        wait = job.next_attempt_at.timestamp() - before
        self.assertTrue(4.9 < wait < 5.2, wait)  # 5s from the header beats the 50ms backoff

    def test_retry_after_is_capped_by_max_backoff(self):
        rec = recorder(self, lambda *a: (503, {"Retry-After": "3600"}))
        r = new_relay(self, [target("a", rec.url)], start=False, base_backoff=100 * MS, max_backoff=2 * SECOND,
                      jitter=lambda: 0)
        r.ingest("DEMO-RB", payload("DEMO-RB"))
        (job,) = r._due()
        before = time.time()
        r._deliver(job)
        self.assertTrue(1.9 < job.next_attempt_at.timestamp() - before < 2.2)


class RestartTests(unittest.TestCase):
    def test_crash_recovery_redelivers_pending_jobs(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        down = recorder(self, lambda *a: 503)
        first = new_relay(self, [target("a", down.url)], data_dir=tmp.name, base_backoff=HOUR, max_backoff=HOUR)
        first.ingest("DEMO-C1", payload("DEMO-C1"))
        wait_for(self, "first attempt", lambda: first.snapshot().retries == 1)
        first.shutdown(5)
        up = recorder(self)
        second = new_relay(self, [target("a", up.url)], data_dir=tmp.name, base_backoff=HOUR, max_backoff=HOUR)
        self.assertEqual(second.snapshot().recovered, 1)
        # The retry time is an hour away, so make the job due now, as a restart after the wait would.
        for j in second.pending.values():
            j.next_attempt_at = j.created_at
        wait_for(self, "redelivery", lambda: second.snapshot().delivered == 1)
        self.assertEqual(up.requests[0][1]["X-Relay-Attempt"], "2")

    def test_seen_markers_survive_a_restart(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        rec = recorder(self)
        first = new_relay(self, [target("a", rec.url)], data_dir=tmp.name)
        first.ingest("DEMO-S1", payload("DEMO-S1"))
        wait_for(self, "delivery", lambda: first.snapshot().delivered == 1)
        first.shutdown(5)
        second = new_relay(self, [target("a", rec.url)], data_dir=tmp.name)
        self.assertEqual(second.ingest("DEMO-S1", payload("DEMO-S1"))[1], True)

    def test_temp_files_from_a_crash_are_removed_at_start(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        Store(tmp.name)
        leftover = os.path.join(tmp.name, PENDING, "x.json.123.tmp")
        open(leftover, "w").close()
        Store(tmp.name)
        self.assertFalse(os.path.exists(leftover))

    def test_graceful_shutdown_finishes_in_flight(self):
        gate = threading.Event()

        def slow(path, key, n):
            gate.wait(5)
            return 200
        rec = recorder(self, slow)
        r = new_relay(self, [target("a", rec.url)])
        r.ingest("DEMO-G1", payload("DEMO-G1"))
        wait_for(self, "request in flight", lambda: r.targets["a"].active == 1)
        threading.Timer(0.1, gate.set).start()
        r.shutdown(5)
        self.assertEqual(r.snapshot().delivered, 1)
        with self.assertRaises(ShuttingDown):
            r.ingest("DEMO-G2", payload("DEMO-G2"))
        with self.assertRaises(ShuttingDown):
            r.replay([])

    def test_grace_period_ends_and_the_job_stays_pending(self):
        gate = threading.Event()
        self.addCleanup(gate.set)
        rec = recorder(self, lambda *a: (gate.wait(10), 200)[1])
        r = new_relay(self, [target("a", rec.url)])
        r.ingest("DEMO-G3", payload("DEMO-G3"))
        wait_for(self, "request in flight", lambda: r.targets["a"].active == 1)
        with self.assertRaises(TimeoutError):
            r.shutdown(0.1)
        s = r.snapshot()
        self.assertEqual((s.pending, s.delivered, s.dead, s.retries), (1, 0, 0, 0))
        self.assertTrue(r.store.has_job(PENDING, event_id("DEMO-G3") + "__a"))


class RoutingTests(unittest.TestCase):
    def test_routing_by_event_type(self):
        every, ship, shipped = recorder(self), recorder(self), recorder(self)
        r = new_relay(self, [target("all", every.url), target("ship", ship.url, event_types=["shipment.*"]),
                             target("shipped", shipped.url, event_types=["shipment.shipped"])])
        events = [("E1", typed("E1", "shipment.created"), (1, 1, 0)), ("E2", typed("E2", "shipment.shipped"), (1, 1, 1)),
                  ("E3", typed("E3", "inventory.adjusted"), (1, 0, 0)), ("E4", b'{"id":"E4"}', (1, 0, 0))]
        self.assertEqual(r.route(events[1][1]), ["all", "ship", "shipped"])
        for key, body, _ in events:
            r.ingest(key, body)
        total = sum(sum(w) for _, _, w in events)
        wait_for(self, "routed deliveries", lambda: r.snapshot().delivered == total)
        time.sleep(0.03)  # a wrong extra delivery would show up now
        for key, _, want in events:
            self.assertEqual((every.count(key), ship.count(key), shipped.count(key)), want, key)

    def test_unrouted_event_is_recorded_not_queued(self):
        rec = recorder(self)
        r = new_relay(self, [target("ship", rec.url, event_types=["shipment.*"])])
        self.assertEqual(r.ingest("DEMO-INV-1", typed("DEMO-INV-1", "inventory.adjusted"))[1], False)
        s = r.snapshot()
        self.assertEqual((s.received, s.unrouted, s.pending), (1, 1, 0))
        self.assertEqual(r.ingest("DEMO-INV-1", typed("DEMO-INV-1", "inventory.adjusted"))[1], True)
        time.sleep(0.03)
        self.assertEqual(rec.count(), 0)

    def test_route_on_a_nested_field(self):
        rec = recorder(self)
        r = new_relay(self, [target("ship", rec.url, event_types=["shipment.*"]), target("any", rec.url)],
                      start=False, event_type_field="meta.type")
        self.assertEqual(r.route(b'{"meta":{"type":"shipment.created"}}'), ["any", "ship"])
        self.assertEqual(r.route(b'{"event_type":"shipment.created"}'), ["any"])  # top-level type is not read
        self.assertEqual(r.route(b'{"meta":{"type":5}}'), ["any"])


class SignedTargetTests(unittest.TestCase):
    def test_every_attempt_has_a_valid_fresh_signature(self):
        rec = recorder(self, lambda path, key, n: 503 if n == 1 else 200)
        r = new_relay(self, [target("a", rec.url, secret="demo-secret-not-real")])
        r.ingest("DEMO-SIG", payload("DEMO-SIG"))
        wait_for(self, "delivery", lambda: r.snapshot().delivered == 1)
        self.assertEqual(len(rec.requests), 2)
        for _, headers, body in rec.requests:
            sign.verify("demo-secret-not-real", headers, body, time.time(), 300)


class LimitTests(unittest.TestCase):
    def test_breaker_opens_holds_calls_and_recovers(self):
        state = {"up": False}
        rec = recorder(self, lambda *a: 200 if state["up"] else 503)
        r = new_relay(self, [target("a", rec.url, breaker_failures=3, breaker_cooldown=300 * MS)],
                      max_attempts=50, base_backoff=MS, max_backoff=2 * MS)
        for i in range(6):
            r.ingest("DEMO-B%d" % i, payload("DEMO-B%d" % i))
        wait_for(self, "breaker open", lambda: r.target_status()[0].breaker == "open")
        at_open = rec.count()
        time.sleep(0.1)
        self.assertLessEqual(rec.count() - at_open, 1)  # held calls: nothing goes out during the cooldown
        self.assertEqual(r.snapshot().dead, 0)  # waiting does not use up attempts
        state["up"] = True
        wait_for(self, "all delivered", lambda: r.snapshot().delivered == 6)
        st = r.target_status()[0]
        self.assertEqual(st.breaker, "closed")
        self.assertGreaterEqual(st.breaker_opens, 1)

    def test_breaker_ignores_rejected_events(self):
        rec = recorder(self, lambda *a: 422)
        r = new_relay(self, [target("a", rec.url, breaker_failures=2)])
        for i in range(5):
            r.ingest("DEMO-R%d" % i, payload("DEMO-R%d" % i))
        wait_for(self, "five dead", lambda: r.snapshot().dead == 5)
        st = r.target_status()[0]
        self.assertEqual((st.breaker, st.breaker_opens), ("closed", 0))

    def test_max_concurrent_caps_calls_in_flight(self):
        lock = threading.Lock()
        live = {"now": 0, "max": 0}

        def slow(path, key, n):
            with lock:
                live["now"] += 1
                live["max"] = max(live["max"], live["now"])
            time.sleep(0.05)
            with lock:
                live["now"] -= 1
            return 200
        rec = recorder(self, slow)
        r = new_relay(self, [target("a", rec.url, max_concurrent=1)], workers=4)
        for i in range(4):
            r.ingest("DEMO-M%d" % i, payload("DEMO-M%d" % i))
        wait_for(self, "four deliveries", lambda: r.snapshot().delivered == 4)
        self.assertEqual(live["max"], 1)

    def test_rate_limit_spaces_calls(self):
        rec = recorder(self)
        r = new_relay(self, [target("a", rec.url, rate_per_sec=20, burst=1)])
        start = time.perf_counter()
        for i in range(4):
            r.ingest("DEMO-L%d" % i, payload("DEMO-L%d" % i))
        wait_for(self, "four deliveries", lambda: r.snapshot().delivered == 4)
        # One token at the start, then one per 50ms: the fourth call is about 150ms after the first.
        self.assertGreaterEqual(time.perf_counter() - start, 0.12)


class HousekeepingTests(unittest.TestCase):
    def test_orphan_jobs_are_reported_and_dead_lettered(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        first = new_relay(self, [target("old-wms", "http://127.0.0.1:1/in"), target("erp-v1", "http://127.0.0.1:1/in"),
                                 target("wms", "http://127.0.0.1:1/in")], start=False, data_dir=tmp.name)
        for key, name in [("A", "old-wms"), ("B", "old-wms"), ("C", "erp-v1")]:
            j = _job(key, name)
            first.store.save_job(PENDING, j)
        logs = []
        r = new_relay(self, [target("wms", "http://127.0.0.1:1/in")], start=False, data_dir=tmp.name, logger=logs.append)
        self.assertEqual(r.orphan_targets(), {"old-wms": 2, "erp-v1": 1})
        self.assertIn('WARNING   2 pending job(s) for target "old-wms", which is not configured; '
                      "they will go to the dead-letter store", logs)
        self.assertIn('WARNING   1 pending job(s) for target "erp-v1", which is not configured; '
                      "they will go to the dead-letter store", logs)
        self.assertEqual(r.snapshot().unknown_target, 3)
        r.start()
        wait_for(self, "orphans dead-lettered", lambda: r.snapshot().dead == 3)
        self.assertEqual(r.orphan_targets(), {})
        self.assertEqual({j.last_error for j in r.dead_letters()},
                         {'target "old-wms" is not configured', 'target "erp-v1" is not configured'})

    def test_seen_ttl_removes_old_markers_only(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        rec = recorder(self)
        first = new_relay(self, [target("a", rec.url)], start=False, data_dir=tmp.name)
        first.ingest("DEMO-OLD", payload("DEMO-OLD"))
        first.ingest("DEMO-NEW", payload("DEMO-NEW"))
        old = os.path.join(tmp.name, "seen", event_id("DEMO-OLD"))
        week_ago = time.time() - 8 * 24 * 3600
        os.utime(old, (week_ago, week_ago))
        r = new_relay(self, [target("a", rec.url)], start=False, data_dir=tmp.name, seen_ttl=7 * 24 * HOUR)
        self.assertEqual(r.snapshot().seen_pruned, 1)
        self.assertFalse(os.path.exists(old))
        self.assertTrue(os.path.exists(os.path.join(tmp.name, "seen", event_id("DEMO-NEW"))))
        self.assertEqual(r.ingest("DEMO-OLD", payload("DEMO-OLD"))[1], False)  # a pruned key is a new event
        self.assertEqual(r.ingest("DEMO-NEW", payload("DEMO-NEW"))[1], True)

    def test_seen_ttl_zero_prunes_nothing(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        rec = recorder(self)
        first = new_relay(self, [target("a", rec.url)], start=False, data_dir=tmp.name)
        first.ingest("DEMO-OLD", payload("DEMO-OLD"))
        os.utime(os.path.join(tmp.name, "seen", event_id("DEMO-OLD")), (1, 1))
        r = new_relay(self, [target("a", rec.url)], start=False, data_dir=tmp.name)
        self.assertEqual(r.snapshot().seen_pruned, 0)

    def test_delete_and_purge_dead_jobs(self):
        rec = recorder(self, lambda *a: 422)
        r = new_relay(self, [target("a", rec.url)])
        for k in ("DEMO-P1", "DEMO-P2", "DEMO-P3"):
            r.ingest(k, payload(k))
        wait_for(self, "three dead", lambda: r.snapshot().dead == 3)
        first = event_id("DEMO-P1") + "__a"
        self.assertTrue(r.delete_dead(first))
        self.assertFalse(r.delete_dead(first))
        self.assertFalse(r.delete_dead("../etc/passwd"))
        self.assertEqual(r.purge_dead(HOUR), 0)  # younger than an hour: kept
        self.assertEqual(r.snapshot().dead, 2)
        self.assertEqual(r.purge_dead(0), 2)
        s = r.snapshot()
        self.assertEqual((s.dead, s.dead_purged), (0, 3))
        with self.assertRaises(ValueError):
            r.purge_dead(-1)
        self.assertTrue(r.ingest("DEMO-P1", payload("DEMO-P1"))[1])  # the seen marker stays

    def test_purge_does_not_touch_pending_jobs(self):
        rec = recorder(self, lambda *a: 503)
        r = new_relay(self, [target("a", rec.url)], base_backoff=HOUR, max_backoff=HOUR)
        r.ingest("DEMO-PP", payload("DEMO-PP"))
        wait_for(self, "first retry", lambda: r.snapshot().retries == 1)
        self.assertEqual(r.purge_dead(0), 0)
        self.assertEqual(r.snapshot().pending, 1)


def _job(key, name):
    from event_relay.gotime import now_utc
    from event_relay.store import Job
    now = now_utc()
    return Job(id=event_id(key) + "__" + name, event_id=event_id(key), idempotency_key=key, target=name,
               payload=payload(key), next_attempt_at=now, created_at=now)


if __name__ == "__main__":
    unittest.main()
