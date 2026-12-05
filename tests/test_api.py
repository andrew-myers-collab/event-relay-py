import json
import unittest

from event_relay.gotime import HOUR
from event_relay.relay import event_id
from tests.helpers import call, jcall, new_api, new_relay, recorder, target, typed, wait_for

ADMIN = "demo-admin-token-not-real"
INGEST = "demo-ingest-token-not-real"


def api_for(test, targets=None, start=True, **over):
    rec = recorder(test)
    relay = new_relay(test, targets or [target("wms", rec.url)], start=start, **over)
    return relay, new_api(test, relay), rec


class EventEndpointTests(unittest.TestCase):
    def test_post_events_answers_and_counts_targets(self):
        relay, api, _ = api_for(self)
        code, text = call("POST", api.url + "/events", '{"event_id":"DEMO-1","x":1}')[::2]
        self.assertEqual(code, 202)
        self.assertEqual(text, '{"duplicate":false,"event_id":"%s","targets":1}\n' % event_id("DEMO-1"))
        code, _, text = call("POST", api.url + "/events", '{"x":1}', {"Idempotency-Key": "DEMO-1"})
        self.assertEqual(code, 200)
        self.assertIn('"duplicate":true', text)

    def test_post_events_errors(self):
        _, api, _ = api_for(self)
        cases = [
            ("no key", '{"x":1}', {}, 400),
            ("not json", "not json", {"Idempotency-Key": "K"}, 400),
            ("json but not an object", "[1]", {"Idempotency-Key": "K"}, 400),
            ("null", "null", {"Idempotency-Key": "K"}, 400),
            ("event_id not a string", '{"event_id":5}', {}, 400),
            ("blank key", '{"x":1}', {"Idempotency-Key": "   "}, 400),
        ]
        for name, body, headers, want in cases:
            with self.subTest(name):
                self.assertEqual(call("POST", api.url + "/events", body, headers)[0], want)

    def test_body_over_one_mebibyte_is_413(self):
        _, api, _ = api_for(self)
        big = '{"event_id":"K","pad":"%s"}' % ("x" * (1 << 20))
        self.assertEqual(call("POST", api.url + "/events", big)[0], 413)

    def test_unknown_path_is_404_and_wrong_method_is_405(self):
        _, api, _ = api_for(self)
        self.assertEqual(call("GET", api.url + "/nothing")[0], 404)
        code, headers, _ = call("GET", api.url + "/events")
        self.assertEqual((code, headers["Allow"]), (405, "POST"))

    def test_healthz_and_draining(self):
        relay, api, _ = api_for(self)
        code, body = jcall("GET", api.url + "/healthz")
        self.assertEqual((code, body), (200, {"dead": 0, "pending": 0, "status": "ok"}))
        relay.shutdown(5)
        self.assertEqual(call("GET", api.url + "/healthz")[0], 503)
        self.assertEqual(call("POST", api.url + "/events", "{}", {"Idempotency-Key": "K"})[0], 503)


class AdminEndpointTests(unittest.TestCase):
    def setUp(self):
        self.ok = recorder(self)
        self.bad = recorder(self, lambda *a: 422)
        self.down = recorder(self, lambda *a: 503)
        self.relay = new_relay(self, [
            target("bad", self.bad.url),
            target("down", self.down.url, secret="s3cret-value", event_types=["shipment.*"], rate_per_sec=2.5),
            target("ok", self.ok.url)], base_backoff=HOUR, max_backoff=HOUR)
        self.api = new_api(self, self.relay)
        self.relay.ingest("DEMO-ADM-1", typed("DEMO-ADM-1", "shipment.created"))
        wait_for(self, "one delivered, one dead, one retrying",
                 lambda: (lambda s: s.delivered == 1 and s.dead == 1 and s.retries == 1)(self.relay.snapshot()))
        self.eid = event_id("DEMO-ADM-1")

    def get(self, path):
        return jcall("GET", self.api.url + path)

    def test_list_pending_dead_and_all(self):
        code, pending = self.get("/admin/events?state=pending")
        self.assertEqual((code, pending["total"], pending["count"]), (200, 1, 1))
        ev = pending["events"][0]
        self.assertEqual((ev["target"], ev["state"], ev["attempts"], ev["last_error"]), ("down", "pending", 1, "HTTP 503"))
        self.assertNotIn("payload", ev)
        self.assertEqual(list(ev), ["id", "event_id", "idempotency_key", "target", "attempts", "next_attempt_at",
                                    "last_error", "created_at", "state", "in_flight"])
        dead = self.get("/admin/events?state=dead")[1]
        self.assertEqual((dead["total"], dead["events"][0]["target"], dead["events"][0]["state"]), (1, "bad", "dead"))
        self.assertEqual(self.get("/admin/events")[1]["total"], 2)  # the default state is all

    def test_list_filters_and_limit(self):
        self.assertEqual(self.get("/admin/events?target=bad")[1]["total"], 1)
        limited = self.get("/admin/events?limit=1")[1]
        self.assertEqual((limited["total"], limited["count"]), (2, 1))
        empty = self.get("/admin/events?target=nobody")[1]
        self.assertEqual((empty["total"], empty["events"]), (0, []))
        for bad in ("state=done", "limit=abc", "limit=0", "limit=-3"):
            with self.subTest(bad):
                self.assertEqual(self.get("/admin/events?" + bad)[0], 400)

    def test_inspect_by_job_id_and_by_event_id(self):
        one = self.get("/admin/events/%s__down" % self.eid)[1]
        self.assertEqual((one["count"], one["events"][0]["state"]), (1, "pending"))
        self.assertEqual(one["events"][0]["payload"], {"event_type": "shipment.created", "id": "DEMO-ADM-1"})
        self.assertEqual(list(one["events"][0])[-1], "payload")
        both = self.get("/admin/events/" + self.eid)[1]  # the delivered job is gone
        self.assertEqual(both["count"], 2)
        self.assertEqual(self.get("/admin/events/nothing-here")[0], 404)

    def test_targets_show_settings_and_never_the_secret(self):
        code, _, text = call("GET", self.api.url + "/admin/targets")
        self.assertEqual(code, 200)
        self.assertNotIn("s3cret-value", text)
        by_name = {t["name"]: t for t in json.loads(text)}
        d = by_name["down"]
        self.assertEqual((d["signed"], d["burst"], d["rate_per_sec"], d["event_types"]), (True, 3, 2.5, ["shipment.*"]))
        self.assertEqual((d["timeout"], d["max_attempts"]), ("2s", 5))
        o = by_name["ok"]
        self.assertEqual((o["signed"], o["breaker"], o["event_types"], o["rate_per_sec"]), (False, "off", ["*"], 0))

    def test_dead_list_replay_delete_and_purge(self):
        code, dead = self.get("/dead")
        self.assertEqual((code, len(dead), dead[0]["last_error"]), (200, 1, "HTTP 422 (not retryable)"))
        self.assertEqual(jcall("POST", self.api.url + "/dead/replay", '{"ids":["no-such-job"]}')[1], {"replayed": 0})
        self.assertEqual(jcall("DELETE", self.api.url + "/dead/%s__bad" % self.eid)[1], {"deleted": 1})
        self.assertEqual(jcall("DELETE", self.api.url + "/dead/%s__bad" % self.eid)[0], 404)
        self.assertEqual(jcall("POST", self.api.url + "/dead/purge", '{"older_than":"72h"}')[1], {"deleted": 0})

    def test_replay_and_purge_reject_bad_bodies(self):
        for body in ("not json", "[1]", '{"ids":"x"}', '{"ids":[1]}'):
            with self.subTest(replay=body):
                self.assertEqual(call("POST", self.api.url + "/dead/replay", body)[0], 400)
        for body in ("", "{}", '{"older_than":"soon"}', '{"older_than":"-1h"}', '{"older_than":5}',
                     '{"older_than":"1h","extra":1}', "null"):
            with self.subTest(purge=body):
                self.assertEqual(call("POST", self.api.url + "/dead/purge", body)[0], 400)

    def test_metrics_lines(self):
        _, _, text = call("GET", self.api.url + "/metrics")
        for line in ("relay_deliveries_succeeded_total 1\n", "relay_queue_dead 1\n", "relay_queue_pending 1\n",
                     "relay_dead_lettered_total 1\n", "# TYPE relay_jobs_unknown_target gauge\n",
                     "# TYPE relay_delivery_latency_seconds histogram\n"):
            self.assertIn(line, text)
        self.assertNotIn("relay_breaker_state", text)  # no target has a breaker
        self.assertIn('relay_delivery_latency_seconds_count{target="ok"} 1\n', text)


class AuthTests(unittest.TestCase):
    def setUp(self):
        _, self.api, _ = api_for(self, admin_token=ADMIN, ingest_token=INGEST)

    def check_401(self, code, headers, text):
        self.assertEqual(code, 401)
        self.assertEqual(text.strip(), '{"error":"unauthorized"}')
        self.assertEqual(headers["WWW-Authenticate"], "Bearer")

    def test_missing_and_wrong_token_is_401(self):
        self.check_401(*call("GET", self.api.url + "/admin/targets"))
        self.check_401(*call("GET", self.api.url + "/admin/targets", headers={"Authorization": "Bearer wrong"}))
        self.check_401(*call("GET", self.api.url + "/dead", headers={"Authorization": "Basic " + ADMIN}))
        self.check_401(*call("POST", self.api.url + "/events", "{}", {"Idempotency-Key": "K"}))

    def test_right_token_is_accepted_and_scheme_ignores_case(self):
        self.assertEqual(call("GET", self.api.url + "/admin/targets", headers={"Authorization": "Bearer " + ADMIN})[0], 200)
        self.assertEqual(call("GET", self.api.url + "/dead", headers={"Authorization": "bearer " + ADMIN})[0], 200)
        code = call("POST", self.api.url + "/events", "{}", {"Idempotency-Key": "K", "Authorization": "Bearer " + INGEST})[0]
        self.assertEqual(code, 202)

    def test_one_token_does_not_open_the_other_path(self):
        self.check_401(*call("GET", self.api.url + "/admin/targets", headers={"Authorization": "Bearer " + INGEST}))
        self.check_401(*call("POST", self.api.url + "/events", "{}", {"Idempotency-Key": "K", "Authorization": "Bearer " + ADMIN}))

    def test_healthz_and_metrics_stay_open(self):
        self.assertEqual(call("GET", self.api.url + "/healthz")[0], 200)
        self.assertEqual(call("GET", self.api.url + "/metrics")[0], 200)

    def test_no_token_means_open(self):
        _, api, _ = api_for(self)
        self.assertEqual(call("GET", api.url + "/admin/targets")[0], 200)


if __name__ == "__main__":
    unittest.main()
