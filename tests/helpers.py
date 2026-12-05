"""Shared test helpers: a recording receiver, a fast relay, polling and HTTP calls."""
import http.client
import json
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from event_relay.api import ApiServer
from event_relay.config import Target
from event_relay.gotime import MS, SECOND
from event_relay.relay import Config, Relay


class Recorder:
    """A fake receiver. respond(path, key, n) returns the status or (status, headers)."""

    def __init__(self, respond=None):
        self.respond = respond or (lambda path, key, n: 200)
        self.requests = []
        self._lock = threading.Lock()
        rec = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(n)
                key = self.headers.get("Idempotency-Key") or ""
                with rec._lock:
                    rec.requests.append((self.path, dict(self.headers.items()), body))
                    nth = sum(1 for p, h, _ in rec.requests if h.get("Idempotency-Key") == key)
                out = rec.respond(self.path, key, nth)
                code, headers = out if isinstance(out, tuple) else (out, {})
                if code == 0:  # hang up without an answer
                    self.close_connection = True
                    return
                self.send_response(code)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", "0")
                self.end_headers()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
        self.url = "http://127.0.0.1:%d" % self.server.server_address[1]

    def count(self, key=None):
        with self._lock:
            return sum(1 for _, h, _ in self.requests if key is None or h.get("Idempotency-Key") == key)

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def recorder(test, respond=None):
    r = Recorder(respond)
    test.addCleanup(r.close)
    return r


def fast_config(data_dir, targets, **over):
    cfg = dict(data_dir=data_dir, targets=targets, workers=2, max_attempts=5,
               base_backoff=5 * MS, max_backoff=20 * MS, timeout=2 * SECOND, poll_interval=5 * MS)
    cfg.update(over)
    return Config(**cfg)


def new_relay(test, targets, start=True, data_dir=None, **over):
    """Open a relay in a temp dir. The cleanup stops it."""
    if data_dir is None:
        tmp = tempfile.TemporaryDirectory()
        test.addCleanup(tmp.cleanup)
        data_dir = tmp.name
    relay = Relay(fast_config(data_dir, targets, **over))
    if start:
        relay.start()

    def stop():
        try:
            relay.shutdown(5)
        except TimeoutError:
            pass
    test.addCleanup(stop)
    return relay


def new_api(test, relay):
    api = ApiServer(relay).start()
    test.addCleanup(api.stop)
    return api


def target(name, url, **kw):
    return Target(name=name, url=url, **kw)


def wait_for(test, what, cond, limit=15.0):
    deadline = time.monotonic() + limit
    while not cond():
        if time.monotonic() > deadline:
            test.fail("timed out waiting for " + what)
        time.sleep(0.005)


def call(method, url, body="", headers=None):
    """Send one request. Return (status, header dict, text)."""
    u = urlsplit(url)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=15)
    try:
        conn.request(method, u.path + ("?" + u.query if u.query else ""), body=body.encode(), headers=headers or {})
        resp = conn.getresponse()
        return resp.status, dict(resp.getheaders()), resp.read().decode()
    finally:
        conn.close()


def jcall(method, url, body="", headers=None):
    code, hdr, text = call(method, url, body, headers)
    return code, json.loads(text)


def typed(ident, typ):
    return json.dumps({"event_type": typ, "id": ident}).encode()
