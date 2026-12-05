import os
import tempfile
import unittest
from unittest import mock

from event_relay.config import (ConfigError, Target, event_type_at, event_type_of, load_config, load_targets,
                                match_event, validate_target)
from event_relay.gotime import MS, SECOND
from event_relay.relay import Relay
from tests.helpers import fast_config


class RoutingRuleTests(unittest.TestCase):
    def test_match_event(self):
        cases = [
            ([], "shipment.created", True), ([], "", True), (["*"], "anything", True), (["*"], "", True),
            (["shipment.created"], "shipment.created", True), (["shipment.created"], "shipment.shipped", False),
            (["shipment.*"], "shipment.created", True), (["shipment.*"], "shipment.created.late", True),
            (["shipment.*"], "shipment", False), (["shipment.*"], "shipments.created", False),
            (["shipment.*"], "", False), (["inventory.*", "shipment.packed"], "shipment.packed", True),
            (["inventory.*", "shipment.packed"], "shipment.shipped", False),
        ]
        for rules, typ, want in cases:
            with self.subTest(rules=rules, typ=typ):
                self.assertEqual(match_event(rules, typ), want)

    def test_event_type_of(self):
        cases = {b'{"event_type":"a.b"}': "a.b", b'{"event_type":7}': "", b'{"other":1}': "", b"not json": "",
                 b'{"event_type":"a","x"}': "", b'{"Event_Type":"a.c"}': "a.c", b"[1]": ""}
        for text, want in cases.items():
            with self.subTest(text):
                self.assertEqual(event_type_of(text), want)

    def test_event_type_at_nested_path(self):
        cases = [
            (b'{"meta":{"type":"shipment.created"}}', "meta.type", "shipment.created"),
            (b'{"meta":{"type":7}}', "meta.type", ""),          # not a string
            (b'{"meta":"x"}', "meta.type", ""),                 # a step is not an object
            (b'{"other":{}}', "meta.type", ""),                 # missing key
            (b'{"event_type":"a.b","meta":{"type":"c.d"}}', "meta.type", "c.d"),  # top-level type is not read
            (b'{"event_type":"a.b"}', "", "a.b"),
            (b'{"event_type":"a.b"}', "event_type", "a.b"),
        ]
        for payload, path, want in cases:
            with self.subTest(payload=payload, path=path):
                self.assertEqual(event_type_at(payload, path), want)


def write_config(test, text):
    tmp = tempfile.TemporaryDirectory()
    test.addCleanup(tmp.cleanup)
    path = os.path.join(tmp.name, "targets.json")
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    return path


class ConfigFileTests(unittest.TestCase):
    def test_load_targets(self):
        path = write_config(self, """{"targets": [
          {"name": "wms", "url": "http://localhost:1/in", "secret": "demo-secret-not-real",
           "event_types": ["shipment.*"], "max_concurrent": 2, "rate_per_sec": 10.5, "burst": 5,
           "breaker_failures": 3, "breaker_cooldown": "250ms", "timeout": "5s", "max_attempts": 4},
          {"name": "billing", "url": "http://localhost:2/in"}]}""")
        got = load_targets(path)
        want = [
            Target(name="wms", url="http://localhost:1/in", secret="demo-secret-not-real", event_types=["shipment.*"],
                   max_concurrent=2, rate_per_sec=10.5, burst=5, breaker_failures=3, breaker_cooldown=250 * MS,
                   timeout=5 * SECOND, max_attempts=4),
            Target(name="billing", url="http://localhost:2/in"),
        ]
        self.assertEqual(got, want)

    def test_load_config_with_event_type_field(self):
        cfg = load_config(write_config(self, '{"event_type_field":"meta.type","targets":[{"name":"a","url":"http://h/"}]}'))
        self.assertEqual((cfg.event_type_field, len(cfg.targets)), ("meta.type", 1))
        self.assertEqual(load_config(write_config(self, '{"targets":[]}')).event_type_field, "")

    def test_bad_files_are_errors(self):
        cases = {
            "unknown field": '{"targets":[{"name":"a","url":"http://h/","max_concurent":2}]}',
            "unknown top field": '{"target":[]}',
            "duration not text": '{"targets":[{"name":"a","url":"http://h/","breaker_cooldown":250}]}',
            "duration not parsed": '{"targets":[{"name":"a","url":"http://h/","breaker_cooldown":"soon"}]}',
            "wrong type": '{"targets":[{"name":"a","url":"http://h/","max_concurrent":"two"}]}',
            "float for int": '{"targets":[{"name":"a","url":"http://h/","max_concurrent":1.5}]}',
            "trailing data": '{"targets":[]} {"targets":[]}',
            "not json": "targets: []",
            "empty": "",
            "not an object": "[]",
        }
        for name, text in cases.items():
            with self.subTest(name), self.assertRaises(ConfigError):
                load_config(write_config(self, text))
        with self.assertRaises(OSError):
            load_config(os.path.join(tempfile.gettempdir(), "event-relay-missing-file.json"))

    def test_error_for_a_typo_names_the_field(self):
        with self.assertRaises(ConfigError) as cm:
            load_config(write_config(self, '{"targets":[{"name":"a","url":"http://h/","max_concurent":2}]}'))
        self.assertIn("max_concurent", str(cm.exception))


class SecretEnvTests(unittest.TestCase):
    def cfg(self, extra):
        return write_config(self, '{"targets":[{"name":"wms","url":"http://h/",%s}]}' % extra)

    def test_secret_comes_from_the_environment(self):
        with mock.patch.dict(os.environ, {"DEMO_SECRET": "from-env-not-real"}):
            t = load_targets(self.cfg('"secret_env":"DEMO_SECRET"'))[0]
        self.assertEqual(t.secret, "from-env-not-real")

    def test_both_secret_and_secret_env_is_an_error(self):
        with mock.patch.dict(os.environ, {"DEMO_SECRET": "x"}), self.assertRaises(ConfigError) as cm:
            load_targets(self.cfg('"secret":"a","secret_env":"DEMO_SECRET"'))
        self.assertIn("not both", str(cm.exception))

    def test_missing_variable_is_an_error_without_a_value(self):
        env = {k: v for k, v in os.environ.items() if k != "DEMO_NO_SUCH_VAR"}
        with mock.patch.dict(os.environ, env, clear=True), self.assertRaises(ConfigError) as cm:
            load_targets(self.cfg('"secret_env":"DEMO_NO_SUCH_VAR"'))
        self.assertIn("DEMO_NO_SUCH_VAR", str(cm.exception))

    def test_empty_variable_is_an_error_and_the_value_is_not_in_the_text(self):
        with mock.patch.dict(os.environ, {"DEMO_EMPTY": ""}), self.assertRaises(ConfigError):
            load_targets(self.cfg('"secret_env":"DEMO_EMPTY"'))


class TargetCheckTests(unittest.TestCase):
    def make(self, **kw):
        return Target(name="wms", url="http://localhost:1/in", **kw)

    def test_bad_settings_are_rejected(self):
        bad = {
            "pattern with space": dict(event_types=["ship ment"]),
            "wildcard in the middle": dict(event_types=["shipment.*.x"]),
            "empty pattern": dict(event_types=[""]),
            "newline at the end": dict(event_types=["a.b\n"]),
            "negative concurrency": dict(max_concurrent=-1),
            "negative rate": dict(rate_per_sec=-1),
            "burst without rate": dict(burst=3),
            "negative breaker": dict(breaker_failures=-1),
            "cooldown without limit": dict(breaker_cooldown=SECOND),
            "negative cooldown": dict(breaker_failures=1, breaker_cooldown=-1),
            "negative burst": dict(rate_per_sec=1, burst=-1),
            "negative timeout": dict(timeout=-1),
            "negative attempts": dict(max_attempts=-1),
        }
        for name, kw in bad.items():
            with self.subTest(name), self.assertRaises(ValueError):
                validate_target(self.make(**kw))

    def test_relay_rejects_bad_targets_and_options(self):
        with tempfile.TemporaryDirectory() as d:
            ok = self.make()
            for name, t in [("bad name", Target(name="a b", url="http://h/")), ("bad scheme", Target(name="a", url="ftp://h/")),
                            ("no host", Target(name="a", url="http:///x"))]:
                with self.subTest(name), self.assertRaises(ValueError):
                    Relay(fast_config(d, [t]))
            with self.assertRaises(ValueError):
                Relay(fast_config(d, [ok, ok]))
            with self.assertRaises(ValueError):
                Relay(fast_config(d, []))
            with self.assertRaises(ValueError):
                Relay(fast_config(d, [ok], event_type_field="meta..type"))
            with self.assertRaises(ValueError):
                Relay(fast_config(d, [ok], seen_ttl=-1))

    def test_defaults_are_applied(self):
        with tempfile.TemporaryDirectory() as d:
            t = self.make(max_concurrent=2, rate_per_sec=2.5, breaker_failures=3)
            r = Relay(fast_config(d, [t]))
            st = r.target_status()[0]
            self.assertEqual((st.burst, st.breaker, st.event_types), (3, "closed", ["*"]))
            self.assertEqual(r.targets["wms"].breaker.cooldown, 30.0)


if __name__ == "__main__":
    unittest.main()
