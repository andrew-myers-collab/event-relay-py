"""A fake HTTP receiver for demos and tests.

It fails a share of requests with 503, rejects one SKU with 422, and counts
duplicate deliveries by idempotency key. It can go fully down and check
request signatures on chosen paths.
"""
import random
import threading
import time
from dataclasses import dataclass, replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from . import sign

SIGNATURE_WINDOW = 5 * 60  # seconds a signed request stays valid


@dataclass
class ReceiverStats:
    attempts: int = 0        # all requests
    failures: int = 0        # simulated 503s
    rejects: int = 0         # 422s for the reject SKU
    unique: int = 0          # distinct (path, key) pairs accepted
    duplicates: int = 0      # accepted again with a key already seen
    verified: int = 0        # signed requests with a valid signature
    bad_signatures: int = 0  # signed requests answered with 401


class Receiver:
    def __init__(self, fail_rate=0.0, seed=1):
        """Fail `fail_rate` (0..1) of the requests. The seed makes the pattern repeatable."""
        self._lock = threading.Lock()
        self.fail_rate = fail_rate
        self.reject_sku = ""
        self.down = False
        self.secrets = {}            # path -> secret for signed paths
        self.seed = seed
        self._accepted = {}          # "path key" -> count of 200 answers
        self._stats = ReceiverStats()
        self._server = None

    def set_reject_sku(self, sku):
        """Answer 422 for bodies that contain the SKU as a JSON string. "" turns this off."""
        with self._lock:
            self.reject_sku = sku

    def set_down(self, down):
        """Answer 503 to every request, or stop that."""
        with self._lock:
            self.down = down

    def set_secret(self, path, secret):
        """Require a valid signature on one path. A bad or old signature gets 401."""
        with self._lock:
            self.secrets[path] = secret

    def stats(self):
        with self._lock:
            return replace(self._stats)

    def _chance(self, path, key, attempt):
        """A repeatable number in [0,1) for one delivery attempt.

        It depends on the seed, the path, the key and the attempt number, not on
        the order of the requests. So the failure pattern does not change with thread timing.
        """
        return random.Random("%s|%s|%s|%s" % (self.seed, path, key, attempt)).random()

    def handle(self, path, headers, body):
        """Answer one request. Return (status, text)."""
        key = headers.get("Idempotency-Key") or ""
        with self._lock:
            st = self._stats
            st.attempts += 1
            secret = self.secrets.get(path)
            if secret is not None:
                try:
                    sign.verify(secret, headers, body, time.time(), SIGNATURE_WINDOW)
                except sign.SignError as e:
                    st.bad_signatures += 1
                    return 401, "bad signature: %s" % e
                st.verified += 1
            if key == "":
                return 400, "missing Idempotency-Key"
            if self.down:
                st.failures += 1
                return 503, "receiver is down"
            if self._chance(path, key, headers.get("X-Relay-Attempt") or "") < self.fail_rate:
                st.failures += 1
                return 503, "simulated outage"
            if self.reject_sku and ('"%s"' % self.reject_sku).encode() in body:
                st.rejects += 1
                return 422, "unknown SKU"
            k = path + " " + key
            if self._accepted.get(k, 0) == 0:
                st.unique += 1
            else:
                st.duplicates += 1
            self._accepted[k] = self._accepted.get(k, 0) + 1
            return 200, '{"status":"accepted"}'

    def start(self):
        """Listen on 127.0.0.1 with a free port. Return the base URL."""
        receiver = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def _serve(self):
                n = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(min(n, 1 << 20)) if n > 0 else b""
                code, text = receiver.handle(urlsplit(self.path).path, self.headers, body)
                data = (text if code == 200 else text + "\n").encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json" if code == 200 else "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_POST = do_PUT = do_GET = _serve

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self._server.daemon_threads = True
        threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
        return "http://127.0.0.1:%d" % self._server.server_address[1]

    def stop(self):
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
