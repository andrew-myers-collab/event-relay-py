import unittest

from event_relay import sign
from event_relay.gotime import (MS, SECOND, format_duration, format_time, now_utc, parse_duration, parse_time,
                                round_ms)
from event_relay.limits import Bucket, Breaker
from event_relay.metrics import Histogram
from event_relay.relay import backoff, event_id, parse_retry_after, retry_delay

SECRET = "demo-secret-not-real"
BODY = b'{"event_id":"DEMO-1"}'


class SignTests(unittest.TestCase):
    def test_known_answer(self):
        # Reference value from the tests of the original (made with an independent HMAC tool).
        want = "sha256=a88e42d15ceaf28e37cfdac9eb5df684e51d863f710e0a78ea8ab1c961395fc6"
        self.assertEqual(sign.sign(SECRET, 1700000000, BODY), want)

    def test_apply_then_verify(self):
        h = {}
        sign.apply(h, SECRET, BODY, 1700000000)
        self.assertEqual(h[sign.TIMESTAMP_HEADER], "1700000000")
        sign.verify(SECRET, h, BODY, 1700000000 + 60, 300)

    def test_verify_rejects(self):
        def signed():
            h = {}
            sign.apply(h, SECRET, BODY, 1700000000)
            return h
        now = 1700000000
        cases = [
            ("wrong secret", signed(), "other", BODY, now, sign.Mismatch),
            ("changed body", signed(), SECRET, BODY + b" ", now, sign.Mismatch),
            ("too old", signed(), SECRET, BODY, now + 600, sign.Expired),
            ("from the future", signed(), SECRET, BODY, now - 600, sign.Expired),
            ("no headers", {}, SECRET, BODY, now, sign.BadTimestamp),
            ("not a number", {sign.TIMESTAMP_HEADER: "12x"}, SECRET, BODY, now, sign.BadTimestamp),
            ("no signature", {sign.TIMESTAMP_HEADER: "1700000000"}, SECRET, BODY, now, sign.Mismatch),
        ]
        for name, h, secret, body, at, want in cases:
            with self.subTest(name), self.assertRaises(want):
                sign.verify(secret, h, body, at, 300)

    def test_moved_timestamp_breaks_signature(self):
        h = {}
        sign.apply(h, SECRET, BODY, 1700000000)
        h[sign.TIMESTAMP_HEADER] = "1700000001"
        with self.assertRaises(sign.Mismatch):
            sign.verify(SECRET, h, BODY, 1700000000, 0)


class TimeTextTests(unittest.TestCase):
    def test_parse_duration(self):
        cases = {"0": 0, "250ms": 250 * MS, "30s": 30 * SECOND, "1h30m": 5400 * SECOND, "1.5s": 1500 * MS,
                 "72h": 72 * 3600 * SECOND, "-5s": -5 * SECOND, "0s": 0, "100us": 100_000, "2m": 120 * SECOND}
        for text, want in cases.items():
            with self.subTest(text):
                self.assertEqual(parse_duration(text), want)

    def test_parse_duration_errors(self):
        for text in ["", "soon", "5", "5x", "ms", "1h 30m", "--1s"]:
            with self.subTest(text), self.assertRaises(ValueError):
                parse_duration(text)

    def test_format_duration(self):
        cases = {0: "0s", 400 * MS: "400ms", 30 * SECOND: "30s", 1500 * MS: "1.5s", 90 * SECOND: "1m30s",
                 7200 * SECOND: "2h0m0s", 42 * MS: "42ms", 500: "500ns", 1500: "1.5µs", -SECOND: "-1s"}
        for ns, want in cases.items():
            with self.subTest(want):
                self.assertEqual(format_duration(ns), want)

    def test_round_ms(self):
        self.assertEqual(round_ms(41_600_000), 42 * MS)
        self.assertEqual(round_ms(41_400_000), 41 * MS)
        self.assertEqual(round_ms(500_000), MS)

    def test_time_round_trip(self):
        t = now_utc()
        self.assertEqual(parse_time(format_time(t)), t)
        self.assertEqual(format_time(parse_time("2026-01-02T03:04:05.120Z")), "2026-01-02T03:04:05.12Z")
        self.assertEqual(format_time(parse_time("0001-01-01T00:00:00Z")), "0001-01-01T00:00:00Z")
        self.assertEqual(parse_time("2026-01-02T03:04:05+01:00").hour, 2)


class LimitTests(unittest.TestCase):
    def test_breaker_state_machine(self):
        t0 = 1000.0
        b = Breaker(3, 1.0)
        # Two failures, a success, two failures: the success resets the count.
        b.failure(t0)
        b.failure(t0)
        b.success()
        self.assertFalse(b.failure(t0) or b.failure(t0), "opened before three failures in a row")
        self.assertTrue(b.failure(t0))
        self.assertEqual((b.state, b.opens), ("open", 1))
        # Open: refuse until the cooldown ends.
        self.assertFalse(b.allow(t0 + 0.999))
        b.success()  # a late result from before the trip changes nothing
        self.assertEqual(b.state, "open")
        # Half-open: exactly one probe.
        t1 = t0 + 1.0
        self.assertTrue(b.allow(t1))
        self.assertEqual(b.state, "half-open")
        self.assertFalse(b.allow(t1))
        # A failed probe opens the breaker again, with a new cooldown.
        self.assertTrue(b.failure(t1))
        self.assertEqual(b.opens, 2)
        self.assertFalse(b.allow(t1 + 0.999))
        # A probe that never finishes can be given back.
        t2 = t1 + 1.0
        self.assertTrue(b.allow(t2))
        b.cancel()
        self.assertTrue(b.allow(t2))
        # A good probe closes the breaker.
        b.success()
        self.assertEqual(b.state, "closed")
        self.assertTrue(b.allow(t2) and b.allow(t2))

    def test_bucket_refills_and_caps(self):
        t0 = 1000.0
        b = Bucket(10, 2, t0)  # 10 per second, burst of 2
        for _ in range(2):
            self.assertTrue(b.ready(t0))
            b.take()
        self.assertFalse(b.ready(t0))
        self.assertFalse(b.ready(t0 + 0.05))
        self.assertTrue(b.ready(t0 + 0.15))  # 0.5 + 1.0 tokens
        b.take()
        self.assertFalse(b.ready(t0 + 0.15))
        late = t0 + 3600
        for _ in range(2):
            self.assertTrue(b.ready(late))
            b.take()
        self.assertFalse(b.ready(late), "bucket grew past its burst size")

    def test_histogram_buckets_and_text(self):
        # Same values and expected counts as the histogram test of the original.
        h = Histogram()
        for ms in (3, 7, 300, 20000):
            h.observe(ms * MS)
        cum, total = h.snapshot()
        self.assertEqual(cum, [1, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 4])
        self.assertAlmostEqual(total, 20.31, places=9)
        text = h.series("relay_x", "wms")
        for line in ['relay_x_bucket{target="wms",le="0.005"} 1\n', 'relay_x_bucket{target="wms",le="1"} 3\n',
                     'relay_x_bucket{target="wms",le="+Inf"} 4\n', 'relay_x_sum{target="wms"} 20.310000\n',
                     'relay_x_count{target="wms"} 4\n']:
            self.assertIn(line, text)


class RetryMathTests(unittest.TestCase):
    def test_backoff_grows_caps_and_jitters(self):
        base, cap = 100 * MS, SECOND
        for attempt, full in [(1, 100 * MS), (2, 200 * MS), (4, 800 * MS), (5, SECOND), (200, SECOND)]:
            with self.subTest(attempt=attempt):
                lo, hi = backoff(attempt, base, cap, 0), backoff(attempt, base, cap, 0.999999)
                self.assertEqual(lo, full // 2)
                self.assertTrue(full * 99 // 100 <= hi <= full)

    def test_retry_delay(self):
        self.assertEqual(retry_delay(SECOND, 10 * SECOND, 3 * SECOND), 3 * SECOND)
        self.assertEqual(retry_delay(5 * SECOND, SECOND, 9 * SECOND), 5 * SECOND)

    def test_parse_retry_after(self):
        day = 24 * 3600 * SECOND
        cases = {"": 0, "12": 12 * SECOND, " 3 ": 3 * SECOND, "-5": 0, "+5": 0, "1.5": 0, "soon": 0,
                 "Wed, 21 Oct 2026 07:28:00 GMT": 0, "99999999999999999999": day, "0": 0}
        for text, want in cases.items():
            with self.subTest(text):
                self.assertEqual(parse_retry_after(text), want)

    def test_event_id_matches_the_original_demo(self):
        # Event IDs printed in the README of the original.
        self.assertEqual(event_id("DEMO-SHP-1001"), "3a76ce30c8ae6abc3a0c0c3cabc8a57e")
        self.assertEqual(event_id("DEMO-INV-2001"), "66aa669aa5c069abbca8f9720919632f")


if __name__ == "__main__":
    unittest.main()
