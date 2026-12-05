"""The HTTP API of the relay.

    POST   /events             store an event (key from Idempotency-Key header or "event_id")
    GET    /dead               list dead-letter jobs
    POST   /dead/replay        replay {"ids":[...]} or all dead jobs when the body is empty
    DELETE /dead/{id}          delete one dead job
    POST   /dead/purge         delete dead jobs older than {"older_than":"72h"}
    GET    /admin/events       list pending and dead jobs (?state=pending|dead|all&target=&limit=)
    GET    /admin/events/{id}  show one job, or all jobs of one event, with payloads
    GET    /admin/targets      show target settings and circuit breaker state
    GET    /metrics            Prometheus text format
    GET    /healthz            200 when running, 503 while shutting down

With ingest_token set, POST /events needs "Authorization: Bearer <token>". With
admin_token set, /dead, /dead/* and /admin/* need the admin token. /metrics and
/healthz stay open.
"""
import hashlib
import hmac
import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from .gotime import parse_duration
from .relay import ShuttingDown
from .store import dumps

MAX_BODY = 1 << 20

_COUNTERS = [  # name, kind, help, Stats field
    ("relay_events_received_total", "counter", "Events accepted (not counting duplicates).", "received"),
    ("relay_events_duplicate_total", "counter", "Events dropped because the idempotency key was seen.", "duplicates"),
    ("relay_delivery_attempts_total", "counter", "HTTP delivery attempts.", "attempts"),
    ("relay_deliveries_succeeded_total", "counter", "Jobs delivered with a 2xx response.", "delivered"),
    ("relay_delivery_retries_total", "counter", "Failed attempts scheduled for retry.", "retries"),
    ("relay_dead_lettered_total", "counter", "Jobs moved to the dead-letter store.", "dead_lettered"),
    ("relay_replayed_total", "counter", "Dead jobs moved back to pending.", "replayed"),
    ("relay_events_unrouted_total", "counter", "Events that no target accepted by its routing rules.", "unrouted"),
    ("relay_recovered_on_start", "gauge", "Pending jobs loaded from disk at start.", "recovered"),
    ("relay_queue_pending", "gauge", "Jobs waiting for delivery.", "pending"),
    ("relay_queue_dead", "gauge", "Jobs in the dead-letter store.", "dead"),
    ("relay_seen_pruned_total", "counter", "Seen markers removed because they were older than the seen TTL.", "seen_pruned"),
    ("relay_jobs_unknown_target", "gauge", "Pending jobs whose target is not configured.", "unknown_target"),
    ("relay_dead_purged_total", "counter", "Dead jobs deleted by DELETE /dead/{id} or POST /dead/purge.", "dead_purged"),
]
_BREAKER_VALUE = {"closed": 0, "open": 1, "half-open": 2}
LATENCY = "relay_delivery_latency_seconds"


class _BadRequest(Exception):
    pass


def _field(obj, name):
    """Find a key of a decoded object, ignoring case (like the original's decoder)."""
    found = None
    for k, v in obj.items():
        if k.lower() == name:
            found = v
    return found


def _read_value(body):
    """Decode the first JSON value of body. An empty body gives None and ok=False."""
    text = body.decode("utf-8", "strict").lstrip(" \t\r\n")
    if not text:
        return None, False
    obj, _ = json.JSONDecoder(parse_constant=_no_constant).raw_decode(text)
    return obj, True


def _no_constant(name):
    raise ValueError(name)


class Handler(BaseHTTPRequestHandler):
    server_version = "event-relay"
    sys_version = ""

    def log_message(self, fmt, *args):  # keep the console quiet
        pass

    @property
    def relay(self):
        return self.server.relay

    # ---- routing

    def _routes(self):
        return [
            ("POST", re.compile(r"/events"), "ingest", self._event),
            ("GET", re.compile(r"/dead"), "admin", self._dead),
            ("POST", re.compile(r"/dead/replay"), "admin", self._replay),
            ("DELETE", re.compile(r"/dead/([^/]+)"), "admin", self._delete_dead),
            ("POST", re.compile(r"/dead/purge"), "admin", self._purge),
            ("GET", re.compile(r"/admin/events"), "admin", self._admin_list),
            ("GET", re.compile(r"/admin/events/([^/]+)"), "admin", self._admin_get),
            ("GET", re.compile(r"/admin/targets"), "admin", self._admin_targets),
            ("GET", re.compile(r"/metrics"), None, self._metrics),
            ("GET", re.compile(r"/healthz"), None, self._health),
        ]

    def _dispatch(self, method):
        parts = urlsplit(self.path)
        allowed = []
        for m, pattern, role, fn in self._routes():
            hit = pattern.fullmatch(parts.path)
            if not hit:
                continue
            if m != method and not (method == "HEAD" and m == "GET"):
                allowed.append(m)
                continue
            if role and not self._authorized(role):
                return
            args = [unquote(g) for g in hit.groups()]
            self._query = parse_qs(parts.query, keep_blank_values=True)
            return fn(*args)
        if allowed:
            self._reply(405, b"Method Not Allowed\n", "text/plain; charset=utf-8", {"Allow": ", ".join(sorted(set(allowed)))})
        else:
            self._reply(404, b"404 page not found\n", "text/plain; charset=utf-8")

    do_GET = lambda self: self._dispatch("GET")        # noqa: E731
    do_POST = lambda self: self._dispatch("POST")      # noqa: E731
    do_DELETE = lambda self: self._dispatch("DELETE")  # noqa: E731
    do_PUT = lambda self: self._dispatch("PUT")        # noqa: E731
    do_PATCH = lambda self: self._dispatch("PATCH")    # noqa: E731
    do_HEAD = lambda self: self._dispatch("HEAD")      # noqa: E731

    def _authorized(self, role):
        """Check the bearer token. An empty token leaves the path open."""
        token = self.relay.cfg.ingest_token if role == "ingest" else self.relay.cfg.admin_token
        if not token:
            return True
        scheme, _, got = (self.headers.get("Authorization") or "").partition(" ")
        want = hashlib.sha256(token.encode()).digest()
        have = hashlib.sha256(got.encode()).digest()  # both sides hashed: same compare time for any length
        if scheme.lower() == "bearer" and hmac.compare_digest(have, want):
            return True
        self._json(401, {"error": "unauthorized"}, {"WWW-Authenticate": "Bearer"})
        return False

    # ---- output

    def _reply(self, code, body, ctype, headers=None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json(self, code, obj, headers=None):
        self._reply(code, (dumps(obj) + "\n").encode(), "application/json", headers)

    def _err(self, e):
        self._json(503 if isinstance(e, ShuttingDown) else 500, {"error": str(e)})

    def _body(self):
        """Read the request body. Return None when it is larger than MAX_BODY."""
        n = int(self.headers.get("Content-Length") or 0)
        if n > MAX_BODY:
            left = min(n, 8 * MAX_BODY)  # read and drop the body, so the client sees the answer
            while left > 0:
                chunk = self.rfile.read(min(left, 65536))
                if not chunk:
                    break
                left -= len(chunk)
            return None
        return self.rfile.read(n) if n > 0 else b""

    # ---- handlers

    def _event(self):
        body = self._body()
        if body is None:
            return self._json(413, {"error": "body too large"})
        try:
            obj = json.loads(body, parse_constant=_no_constant)
        except ValueError:
            obj = None
        if not isinstance(obj, dict):
            return self._json(400, {"error": "body must be a JSON object"})
        key = (self.headers.get("Idempotency-Key") or "").strip()
        if not key:
            v = obj.get("event_id")
            key = v if isinstance(v, str) else ""
        if not key:
            return self._json(400, {"error": "send an Idempotency-Key header or an event_id field"})
        try:
            eid, dup = self.relay.ingest(key, body)
        except ShuttingDown as e:
            return self._err(e)
        self._json(200 if dup else 202, {"duplicate": dup, "event_id": eid, "targets": len(self.relay.route(body))})

    def _admin_list(self):
        state = (self._query.get("state") or [""])[0]
        if state == "":
            state = "all"
        elif state not in ("pending", "dead", "all"):
            return self._json(400, {"error": "state must be pending, dead or all"})
        limit = 0
        raw = (self._query.get("limit") or [""])[0]
        if raw != "":
            if not re.fullmatch(r"[+-]?[0-9]+", raw) or int(raw) < 1:
                return self._json(400, {"error": "limit must be a positive number"})
            limit = int(raw)
        views, total = self.relay.list_jobs(state, (self._query.get("target") or [""])[0], limit)
        self._json(200, {"count": len(views), "events": views, "total": total})

    def _admin_get(self, ident):
        views = self.relay.find_jobs(ident)
        if not views:
            return self._json(404, {"error": "no pending or dead job with this job ID or event ID"})
        self._json(200, {"count": len(views), "events": views})

    def _admin_targets(self):
        self._json(200, [t.to_dict() for t in self.relay.target_status()])

    def _dead(self):
        self._json(200, [j.to_dict() for j in self.relay.dead_letters()])

    def _replay(self):
        body = self._body()
        try:
            if body is None:
                raise _BadRequest
            obj, present = _read_value(body)
            ids = None
            if present and obj is not None:
                if not isinstance(obj, dict):
                    raise _BadRequest
                ids = _field(obj, "ids")
                if ids is not None and not (isinstance(ids, list) and all(isinstance(i, str) for i in ids)):
                    raise _BadRequest
        except (_BadRequest, ValueError):
            return self._json(400, {"error": 'body must be {"ids":[...]} or empty'})
        try:
            n = self.relay.replay(ids)
        except ShuttingDown as e:
            return self._err(e)
        self._json(200, {"replayed": n})

    def _delete_dead(self, job_id):
        if not self.relay.delete_dead(job_id):
            return self._json(404, {"error": "no dead job with this ID"})
        self._json(200, {"deleted": 1})

    def _purge(self):
        bad = {"error": 'body must be {"older_than":"72h"}'}
        body = self._body()
        try:
            obj, _ = _read_value(body) if body is not None else (None, False)
            if not isinstance(obj, dict) or any(k.lower() != "older_than" for k in obj):
                return self._json(400, bad)
            raw = _field(obj, "older_than")
            if not isinstance(raw, str):
                return self._json(400, bad)
            older = parse_duration(raw)
        except ValueError:
            return self._json(400, bad)
        if older < 0:
            return self._json(400, bad)
        self._json(200, {"deleted": self.relay.purge_dead(older)})

    def _health(self):
        s = self.relay.snapshot()
        status, code = ("draining", 503) if self.relay.draining else ("ok", 200)
        self._json(code, {"dead": s.dead, "pending": s.pending, "status": status})

    def _metrics(self):
        r = self.relay
        s = r.snapshot()
        out = []
        for name, kind, text, attr in _COUNTERS:
            out.append("# HELP %s %s\n# TYPE %s %s\n%s %d\n" % (name, text, name, kind, name, getattr(s, attr)))
        # Circuit breaker lines appear only for targets that have a breaker.
        with_breaker = [t for t in r.target_status() if t.breaker != "off"]
        if with_breaker:
            out.append("# HELP relay_breaker_state Circuit breaker per target: 0 closed, 1 open, 2 half-open.\n"
                       "# TYPE relay_breaker_state gauge\n")
            for t in with_breaker:
                out.append('relay_breaker_state{target="%s"} %d\n' % (t.name, _BREAKER_VALUE[t.breaker]))
            out.append("# HELP relay_breaker_opens_total Times the circuit breaker opened.\n"
                       "# TYPE relay_breaker_opens_total counter\n")
            for t in with_breaker:
                out.append('relay_breaker_opens_total{target="%s"} %d\n' % (t.name, t.breaker_opens))
        # Latency of each completed HTTP attempt, per target.
        out.append("# HELP %s Duration of delivery attempts that got an answer or a network error.\n"
                   "# TYPE %s histogram\n" % (LATENCY, LATENCY))
        for name in r.names:
            out.append(r.targets[name].hist.series(LATENCY, name))
        self._reply(200, "".join(out).encode(), "text/plain; version=0.0.4")


class ApiServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, relay, host="127.0.0.1", port=0):
        super().__init__((host, port), Handler)
        self.relay = relay
        self._thread = None

    @property
    def url(self):
        return "http://127.0.0.1:%d" % self.server_address[1]

    def start(self):
        self._thread = threading.Thread(target=self.serve_forever, kwargs={"poll_interval": 0.02}, name="relay-api", daemon=True)
        self._thread.start()
        return self

    def stop(self):
        self.shutdown()
        self.server_close()
