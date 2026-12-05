import time
import unittest

from event_relay import sign
from event_relay.flaky import Receiver
from tests.helpers import call


def post(url, path, key="K1", body='{"sku":"DEMO-1001"}', headers=None):
    h = {"Idempotency-Key": key} if key else {}
    h.update(headers or {})
    return call("POST", url + path, body, h)[0]


class FlakyReceiverTests(unittest.TestCase):
    def start(self, rate=0.0, seed=1):
        r = Receiver(rate, seed)
        url = r.start()
        self.addCleanup(r.stop)
        return r, url

    def test_counts_duplicates_and_rejects(self):
        r, url = self.start()
        r.set_reject_sku("DEMO-BAD-SKU")
        self.assertEqual(post(url, "/a"), 200)
        self.assertEqual(post(url, "/a"), 200)  # same path and key: a duplicate
        self.assertEqual(post(url, "/b"), 200)  # same key, other path: unique
        self.assertEqual(post(url, "/a", key="K2", body='{"sku":"DEMO-BAD-SKU"}'), 422)
        self.assertEqual(post(url, "/a", key=""), 400)
        s = r.stats()
        self.assertEqual((s.attempts, s.unique, s.duplicates, s.rejects), (5, 2, 1, 1))

    def test_down_and_back(self):
        r, url = self.start()
        r.set_down(True)
        self.assertEqual(post(url, "/a"), 503)
        r.set_down(False)
        self.assertEqual(post(url, "/a"), 200)
        self.assertEqual(r.stats().failures, 1)

    def test_checks_the_signature_on_signed_paths_only(self):
        r, url = self.start()
        r.set_secret("/signed", "demo-secret-not-real")
        body = '{"sku":"DEMO-1001"}'
        good = {}
        sign.apply(good, "demo-secret-not-real", body.encode(), time.time())
        self.assertEqual(post(url, "/signed", body=body, headers=good), 200)
        self.assertEqual(post(url, "/signed", body=body), 401)
        old = {}
        sign.apply(old, "demo-secret-not-real", body.encode(), time.time() - 3600)
        self.assertEqual(post(url, "/signed", key="K3", body=body, headers=old), 401)
        self.assertEqual(post(url, "/open", key="K4"), 200)  # no signature needed here
        s = r.stats()
        self.assertEqual((s.verified, s.bad_signatures), (1, 2))

    def test_fails_at_full_rate_and_never_at_zero(self):
        r, url = self.start(rate=1.0)
        self.assertEqual({post(url, "/a", key="K%d" % i) for i in range(5)}, {503})
        r2, url2 = self.start(rate=0.0)
        self.assertEqual({post(url2, "/a", key="K%d" % i) for i in range(5)}, {200})

    def test_the_failure_pattern_depends_on_the_seed_not_on_timing(self):
        first = [Receiver(0.5, 7)._chance("/a", "K", str(n)) for n in range(1, 20)]
        again = [Receiver(0.5, 7)._chance("/a", "K", str(n)) for n in range(1, 20)]
        other = [Receiver(0.5, 8)._chance("/a", "K", str(n)) for n in range(1, 20)]
        self.assertEqual(first, again)
        self.assertNotEqual(first, other)


if __name__ == "__main__":
    unittest.main()
