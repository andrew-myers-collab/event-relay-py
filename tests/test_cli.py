import contextlib
import io
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from event_relay.cli import build_parser, main

ROOT = Path(__file__).resolve().parent.parent


def run_main(*argv):
    """Run main() and return (exit code, stdout, stderr). argparse exits with SystemExit."""
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            code = main(list(argv))
        except SystemExit as e:
            code = e.code
    return code, out.getvalue(), err.getvalue()


class UsageTests(unittest.TestCase):
    def test_no_command_is_a_usage_error(self):
        self.assertEqual(run_main()[0], 2)

    def test_unknown_command_and_option_are_usage_errors(self):
        self.assertEqual(run_main("nope")[0], 2)
        self.assertEqual(run_main("relay", "--no-such-option")[0], 2)
        self.assertEqual(run_main("demo", "--fail-rate", "lots")[0], 2)

    def test_bad_duration_and_target_are_usage_errors(self):
        code, _, err = run_main("relay", "--base-backoff", "soon")
        self.assertEqual(code, 2)
        self.assertIn("invalid duration", err)
        self.assertEqual(run_main("relay", "--target", "no-equals-sign")[0], 2)

    def test_defaults_match_the_original(self):
        a = build_parser().parse_args(["relay"])
        self.assertEqual((a.addr, a.data, a.workers, a.max_attempts), (":8080", "data", 4, 8))
        self.assertEqual((a.base_backoff, a.max_backoff, a.timeout, a.grace), (500_000_000, 30_000_000_000, 10_000_000_000, 15_000_000_000))
        d = build_parser().parse_args(["demo"])
        self.assertEqual((d.fail_rate, d.seed), (0.4, 7))

    def test_single_dash_options_still_work(self):
        a = build_parser().parse_args(["relay", "-addr", ":9", "-seen-ttl", "168h", "-target", "wms=http://h/in"])
        self.assertEqual((a.addr, a.seen_ttl, a.target[0].name), (":9", 168 * 3600 * 10 ** 9, "wms"))


class InputErrorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def relay_args(self, *extra):
        return ["relay", "--data", os.path.join(self.tmp.name, "q"), "--addr", "127.0.0.1:0", *extra]

    def test_missing_config_file_exits_1(self):
        code, _, err = run_main(*self.relay_args("--config", os.path.join(self.tmp.name, "missing.json")))
        self.assertEqual(code, 1)
        self.assertIn("relay ", err)

    def test_empty_config_file_exits_1(self):
        path = os.path.join(self.tmp.name, "empty.json")
        open(path, "w").close()
        self.assertEqual(run_main(*self.relay_args("--config", path))[0], 1)

    def test_bad_value_in_config_file_exits_1(self):
        path = os.path.join(self.tmp.name, "bad.json")
        Path(path).write_text('{"targets":[{"name":"a","url":"http://h/","max_concurrent":-1}]}', encoding="utf-8")
        code, _, err = run_main(*self.relay_args("--config", path))
        self.assertEqual(code, 1)
        self.assertIn("max_concurrent must not be negative", err)

    def test_no_target_exits_1(self):
        code, _, err = run_main(*self.relay_args())
        self.assertEqual(code, 1)
        self.assertIn("at least one target is required", err)

    def test_bad_listen_address_exits_1(self):
        self.assertEqual(run_main(*self.relay_args("--target", "wms=http://h/in", "--addr", "nonsense"))[0], 1)


class DemoTests(unittest.TestCase):
    def test_demo_exits_0_and_prints_the_summary_lines(self):
        proc = subprocess.run([sys.executable, "-m", "event_relay", "demo"], cwd=ROOT, capture_output=True,
                              text=True, encoding="utf-8", timeout=120)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        for line in ("== 1. post synthetic shipment events (the first one twice)",
                     "== OK: all 6 shipment events reached both targets; the duplicate post was dropped",
                     "== 6. second relay, with 4 targets read from a JSON config file",
                     "== OK: routing, signatures, limits, breaker and admin endpoints worked as expected",
                     "== OK: the dead-letter store is empty"):
            self.assertIn(line, proc.stdout)

    def test_demo_part_two_lines_match_the_readme_of_the_original(self):
        proc = subprocess.run([sys.executable, "-m", "event_relay", "demo"], cwd=ROOT, capture_output=True,
                              text=True, encoding="utf-8", timeout=120)
        for line in ("  wms      types=[shipment.*] signed=true max_concurrent=2 rate=0/s breaker_after=0",
                     "  audit    types=[] signed=false max_concurrent=0 rate=20/s breaker_after=0",
                     "POST /events DEMO-INV-2001  inventory.adjusted -> 202, routed to 2 target(s)",
                     "GET /admin/events?state=pending&target=legacy -> 7 job(s)",
                     "  target audit    breaker=off       opens=0 in_flight=0",
                     "== receiver A: 15 requests, 13 unique deliveries, 6 signed requests verified, 0 bad signatures"):
            self.assertIn(line, proc.stdout)


if __name__ == "__main__":
    unittest.main()
