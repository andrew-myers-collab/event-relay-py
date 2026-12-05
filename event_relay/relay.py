"""The relay: accepts JSON events, keeps them in a file-backed queue and delivers
them to HTTP targets with retries, backoff and a dead-letter store.

Each target can have routing rules, a request signature, a circuit breaker and
limits on concurrency and rate.
"""
import hashlib
import http.client
import math
import queue
import random
import re
import threading
import time
from dataclasses import dataclass
from datetime import timedelta
from urllib.parse import urlsplit

from . import sign
from .config import (DEFAULT_BREAKER_COOLDOWN, DEFAULT_EVENT_TYPE_FIELD, TARGET_NAME,
                     event_type_at, match_event, validate_target)
from .gotime import (HOUR, MS, SECOND, ZERO_TIME, add_ns, format_duration, now_utc, round_ms)
from .limits import Bucket, Breaker
from .metrics import Histogram
from .store import DEAD, PENDING, Job, Store

MAX_RETRY_AFTER = 24 * HOUR      # caps a Retry-After value
SEEN_PRUNE_EVERY = 3600.0        # seconds between two prunes of the seen markers
JOB_ID = re.compile(r"[A-Za-z0-9_-]{1,200}")


class ShuttingDown(Exception):
    """The relay no longer accepts work."""

    def __init__(self):
        super().__init__("relay is shutting down")


@dataclass
class Config:
    """Relay settings. Zero values get defaults. Durations are nanoseconds."""
    data_dir: str = ""
    targets: list = None
    workers: int = 0              # parallel deliveries (default 4)
    max_attempts: int = 0         # attempts before dead letter (default 8)
    base_backoff: int = 0         # first retry delay (default 500ms)
    max_backoff: int = 0          # delay cap (default 30s)
    timeout: int = 0              # per-request timeout (default 10s)
    poll_interval: int = 0        # scheduler tick (default 20ms)
    logger: object = None         # callable that takes one line of text; None = no log
    jitter: object = None         # callable that returns [0,1); None = random.random
    seen_ttl: int = 0             # how long a seen marker is kept; 0 = forever
    admin_token: str = ""         # guards /admin/*, /dead and /dead/*; empty = open
    ingest_token: str = ""        # guards POST /events; empty = open
    event_type_field: str = ""    # dotted path of the event type; empty = event_type


@dataclass
class Stats:
    """A point-in-time copy of the relay counters."""
    received: int = 0
    duplicates: int = 0
    delivered: int = 0
    attempts: int = 0
    retries: int = 0
    dead_lettered: int = 0
    replayed: int = 0
    recovered: int = 0
    unrouted: int = 0
    pending: int = 0
    dead: int = 0
    seen_pruned: int = 0
    unknown_target: int = 0      # pending jobs whose target is not configured
    dead_purged: int = 0


@dataclass
class TargetStatus:
    """A target as the admin API shows it. It never holds the secret."""
    name: str
    url: str
    event_types: list
    signed: bool
    max_concurrent: int
    rate_per_sec: float
    burst: int
    in_flight: int
    breaker: str           # "off", "closed", "open" or "half-open"
    breaker_opens: int
    timeout: int           # nanoseconds, after the global default
    max_attempts: int      # after the global default

    def to_dict(self):
        rate = int(self.rate_per_sec) if float(self.rate_per_sec).is_integer() else self.rate_per_sec
        return {
            "name": self.name, "url": self.url, "event_types": self.event_types, "signed": self.signed,
            "max_concurrent": self.max_concurrent, "rate_per_sec": rate, "burst": self.burst,
            "in_flight": self.in_flight, "breaker": self.breaker, "breaker_opens": self.breaker_opens,
            "timeout": format_duration(self.timeout), "max_attempts": self.max_attempts,
        }


class _TargetState:
    """A target plus its runtime state. Relay.mu guards active, breaker and bucket."""

    def __init__(self, target):
        self.t = target
        self.hist = Histogram()
        self.breaker = None   # None when the breaker is off
        self.bucket = None    # None when there is no rate limit
        self.active = 0       # deliveries dispatched and not yet finished

    def timeout(self, global_ns):
        return self.t.timeout if self.t.timeout > 0 else global_ns

    def max_attempts(self, global_n):
        return self.t.max_attempts if self.t.max_attempts > 0 else global_n

    def admit(self, now):
        """Decide whether one more job may go to the target now.

        When it returns True, the caller must run the job and then release it.
        """
        t = self.t
        if t.max_concurrent > 0 and self.active >= t.max_concurrent:
            return False
        if self.bucket is not None and not self.bucket.ready(now):
            return False
        # The breaker goes last because allow may grant a half-open probe.
        if self.breaker is not None and not self.breaker.allow(now):
            return False
        if self.bucket is not None:
            self.bucket.take()
        self.active += 1
        return True


def event_id(key):
    """Turn an idempotency key into a short, file-safe ID."""
    return hashlib.sha256(key.encode()).hexdigest()[:32]


def backoff(attempt, base, max_ns, rnd):
    """Return the delay in ns before retry number `attempt` (1-based).

    The delay doubles each time up to max. "Equal jitter" keeps half of the
    delay fixed and makes the other half random.
    """
    d = max_ns
    if 1 <= attempt <= 32:
        b = base << (attempt - 1)
        b = (b + 2 ** 63) % 2 ** 64 - 2 ** 63  # wrap like a 64-bit integer
        if 0 < b < max_ns:
            d = b
    return d // 2 + int(rnd * float(d // 2))


def retry_delay(backoff_ns, retry_after_ns, limit_ns):
    """The larger of the backoff and the Retry-After value, capped at limit."""
    return min(max(backoff_ns, retry_after_ns), limit_ns)


def parse_retry_after(value):
    """Read a Retry-After header in whole seconds.

    Return 0 for an empty, negative, fractional or date value, so the backoff applies.
    """
    value = (value or "").strip()
    if not re.fullmatch(r"[0-9]+", value):
        return 0
    if int(value) > MAX_RETRY_AFTER // SECOND:
        return MAX_RETRY_AFTER
    return int(value) * SECOND


class Relay:
    def __init__(self, cfg):
        """Open the store and load the jobs that were pending before a restart."""
        if not cfg.data_dir:
            raise ValueError("data_dir is required")
        if not cfg.targets:
            raise ValueError("at least one target is required")
        if cfg.seen_ttl < 0:
            raise ValueError("seen_ttl must not be negative")
        c = self.cfg = Config(**vars(cfg))
        c.event_type_field = c.event_type_field or DEFAULT_EVENT_TYPE_FIELD
        for part in c.event_type_field.split("."):
            if part == "":
                raise ValueError('bad event_type_field "%s" (use a dotted path such as meta.type)' % c.event_type_field)
        c.workers = c.workers or 4
        c.max_attempts = c.max_attempts or 8
        c.base_backoff = c.base_backoff or 500 * MS
        c.max_backoff = c.max_backoff or 30 * SECOND
        c.timeout = c.timeout or 10 * SECOND
        c.poll_interval = c.poll_interval or 20 * MS
        c.jitter = c.jitter or random.random

        self.targets = {}
        self.names = []
        for t in c.targets:
            self._add_target(t)
        self.names.sort()

        self.store = Store(c.data_dir)
        self.ingest_lock = threading.Lock()   # makes the seen check and the write one step
        self.mu = threading.Lock()            # guards pending, inflight, dead_count and target state
        self.pending = {}
        self.inflight = set()
        jobs = self.store.load_jobs(PENDING)
        for j in jobs:
            self.pending[j.id] = j
        self._counts = {k: 0 for k in ("received", "duplicates", "delivered", "attempts", "retries",
                                       "dead_lettered", "replayed", "unrouted", "seen_pruned", "dead_purged")}
        self._counts["recovered"] = len(jobs)
        self._count_lock = threading.Lock()
        self.dead_count = len(self.store.load_jobs(DEAD))

        self._work = queue.SimpleQueue()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._cancelled = threading.Event()   # set to abort the requests in flight
        self._draining = threading.Event()
        self._conns = set()
        self._conn_lock = threading.Lock()
        self._threads = []
        self._last_ingest = ZERO_TIME
        self._last_prune = time.perf_counter()

        orphans = self.orphan_targets()
        for name in sorted(orphans):
            self.log('WARNING   %d pending job(s) for target "%s", which is not configured; '
                     "they will go to the dead-letter store" % (orphans[name], name))
        if c.seen_ttl > 0:
            self._prune_seen()

    def _add_target(self, t):
        if not TARGET_NAME.fullmatch(t.name):
            raise ValueError('bad target name "%s"' % t.name)
        u = urlsplit(t.url)
        if u.scheme not in ("http", "https") or not u.netloc:
            raise ValueError('bad URL for target %s: "%s"' % (t.name, t.url))
        validate_target(t)
        if t.name in self.targets:
            raise ValueError('duplicate target "%s"' % t.name)
        ts = _TargetState(t)
        if t.breaker_failures > 0:
            ts.breaker = Breaker(t.breaker_failures, (t.breaker_cooldown or DEFAULT_BREAKER_COOLDOWN) / SECOND)
        if t.rate_per_sec > 0:
            burst = t.burst or max(1, math.ceil(t.rate_per_sec))
            ts.bucket = Bucket(t.rate_per_sec, burst, time.perf_counter())
        self.targets[t.name] = ts
        self.names.append(t.name)

    # ---- small helpers

    def log(self, line):
        if self.cfg.logger is not None:
            self.cfg.logger(line)

    def _count(self, name, n=1):
        with self._count_lock:
            self._counts[name] += n

    @property
    def draining(self):
        return self._draining.is_set()

    def orphan_targets(self):
        """Return, per target name that is not configured, the number of pending jobs for it.

        Such jobs come from an earlier run with a different config. They go to
        the dead-letter store when they are due.
        """
        with self.mu:
            out = {}
            for j in self.pending.values():
                if j.target not in self.targets:
                    out[j.target] = out.get(j.target, 0) + 1
            return out

    def _prune_seen(self):
        """Remove the seen markers older than seen_ttl. A prune cannot run between
        the seen check and the write of an ingest."""
        self._last_prune = time.perf_counter()
        with self.ingest_lock:
            try:
                n, err = self.store.prune_seen(time.time() - self.cfg.seen_ttl / SECOND), None
            except OSError as e:
                n, err = 0, e
        self._count("seen_pruned", n)
        if err is not None:
            self.log("cannot prune seen markers: %s" % err)
        if n > 0:
            self.log("pruned %d seen marker(s) older than %s" % (n, format_duration(self.cfg.seen_ttl)))

    def route(self, payload):
        """Return the names of the targets that take this payload."""
        typ = event_type_at(payload, self.cfg.event_type_field)
        return [n for n in self.names if match_event(self.targets[n].t.event_types, typ)]

    # ---- intake

    def ingest(self, key, payload):
        """Store one event for every target whose routing rules accept it.

        Return (event_id, duplicate). An event that no target accepts is recorded
        as seen and counted as unrouted. A key that was seen before stores nothing.
        """
        if self.draining:
            raise ShuttingDown()
        eid = event_id(key)
        with self.ingest_lock:
            if self.store.seen(eid):
                self._count("duplicates")
                return eid, True
            now = now_utc()
            if now <= self._last_ingest:  # keep created_at in arrival order on a coarse clock
                now = self._last_ingest + timedelta(microseconds=1)
            self._last_ingest = now
            jobs = []
            for name in self.route(payload):
                j = Job(id=eid + "__" + name, event_id=eid, idempotency_key=key, target=name,
                        payload=payload, next_attempt_at=now, created_at=now)
                # Write the jobs before the seen marker. A crash between the two
                # lets the client retry, which rewrites the same job files.
                self.store.save_job(PENDING, j)
                jobs.append(j)
            self.store.mark_seen(eid)
            with self.mu:
                for j in jobs:
                    self.pending.setdefault(j.id, j)
            self._count("received")
            if not jobs:
                self._count("unrouted")
        self._wake.set()
        return eid, False

    # ---- run and stop

    def start(self):
        """Start the scheduler and the worker pool."""
        self._threads = [threading.Thread(target=self._schedule, name="relay-scheduler", daemon=True)]
        self._threads += [threading.Thread(target=self._worker, name="relay-worker-%d" % i, daemon=True)
                          for i in range(self.cfg.workers)]
        for t in self._threads:
            t.start()

    def shutdown(self, timeout=None):
        """Stop intake and let the in-flight deliveries finish.

        If `timeout` (seconds) ends first, abort the open requests and raise
        TimeoutError. Those jobs stay in the pending directory and go out again
        after the next start.
        """
        self._draining.set()
        self._stop.set()
        self._wake.set()
        deadline = None if timeout is None else time.perf_counter() + timeout
        late = False
        for t in self._threads:
            t.join(None if deadline is None else max(0.0, deadline - time.perf_counter()))
            if t.is_alive():
                late = True
                break
        if late:
            self._cancel()
            for t in self._threads:
                t.join()
            raise TimeoutError("grace period ended")
        self._cancel()

    def _cancel(self):
        self._cancelled.set()
        with self._conn_lock:
            for conn in list(self._conns):
                try:
                    conn.close()
                except OSError:
                    pass

    def _schedule(self):
        tick = self.cfg.poll_interval / SECOND
        try:
            while not self._stop.is_set():
                self._wake.wait(tick)
                self._wake.clear()
                if self._stop.is_set():
                    break
                if self.cfg.seen_ttl > 0 and time.perf_counter() - self._last_prune >= SEEN_PRUNE_EVERY:
                    self._prune_seen()
                for j in self._due():
                    self._work.put(j)
        finally:
            for _ in range(self.cfg.workers):
                self._work.put(None)

    def _worker(self):
        while True:
            j = self._work.get()
            if j is None:
                return
            if self._stop.is_set():
                with self.mu:  # shutdown began: give the job back, do not send it
                    self._release(j)
                continue
            self._deliver(j)

    def _due(self):
        """Mark and return the jobs that may go out now.

        Their retry time has come and their target accepts one more call
        (concurrency cap, rate limit and circuit breaker). Jobs that wait for a
        limit stay pending and do not use up an attempt. Older jobs go first.
        """
        with self.mu:
            now_t = now_utc()
            now = time.perf_counter()
            ready = [j for jid, j in self.pending.items() if jid not in self.inflight and j.next_attempt_at <= now_t]
            ready.sort(key=lambda j: (j.next_attempt_at, j.id))
            out = []
            for j in ready:
                # A job for an unknown target goes out so that post can dead-letter it.
                ts = self.targets.get(j.target)
                if ts is not None and not ts.admit(now):
                    continue
                self.inflight.add(j.id)
                out.append(j)
            return out

    def _release(self, j):
        """End the dispatch of a job. The caller holds self.mu."""
        self.inflight.discard(j.id)
        ts = self.targets.get(j.target)
        if ts is not None:
            ts.active -= 1

    # ---- delivery

    def _deliver(self, j):
        ts = self.targets.get(j.target)  # None for an unknown target
        start = time.perf_counter_ns()
        permanent, retry_after, err = self._post(j)
        elapsed = time.perf_counter_ns() - start
        aborted = err is not None and self._cancelled.is_set()
        if ts is not None and not aborted:
            ts.hist.observe(elapsed)
        with self.mu:
            try:
                self._finish(j, ts, permanent, retry_after, err, aborted)
            finally:
                self._release(j)

    def _finish(self, j, ts, permanent, retry_after, err, aborted):
        """Record the result of one attempt. The caller holds self.mu."""
        if aborted:
            if ts is not None and ts.breaker is not None:
                ts.breaker.cancel()
            return  # shutdown aborted the request; the job stays as it was
        if ts is not None and ts.breaker is not None:
            # A 4xx answer shows that the target is up, so it is not a failure.
            if err is None or permanent:
                ts.breaker.success()
            elif ts.breaker.failure(time.perf_counter()):
                self.log("BREAKER   target %s open after %d failures in a row; calls pause for %s" % (
                    ts.t.name, ts.t.breaker_failures,
                    format_duration(int(ts.breaker.cooldown * SECOND))))
        if err is None:
            try:
                self.store.delete_job(PENDING, j.id)
            except OSError as e:
                self.log("cannot remove delivered job %s: %s" % (j.id, e))
            self.pending.pop(j.id, None)
            self._count("delivered")
            self.log("delivered %-14s -> %-8s attempt %d" % (j.idempotency_key, j.target, j.attempts + 1))
            return

        j.attempts += 1
        j.last_error = err
        max_attempts = ts.max_attempts(self.cfg.max_attempts) if ts is not None else self.cfg.max_attempts
        if permanent or j.attempts >= max_attempts:
            j.next_attempt_at = ZERO_TIME
            try:
                self.store.move_job(j, PENDING, DEAD)
            except OSError as e:
                self.log("cannot dead-letter job %s: %s" % (j.id, e))
            self.pending.pop(j.id, None)
            self.dead_count += 1
            self._count("dead_lettered")
            self.log("DEAD      %-14s -> %-8s after %d attempt(s): %s" % (j.idempotency_key, j.target, j.attempts, err))
            return
        wait = backoff(j.attempts, self.cfg.base_backoff, self.cfg.max_backoff, self.cfg.jitter())
        wait = retry_delay(wait, retry_after, self.cfg.max_backoff)
        j.next_attempt_at = add_ns(now_utc(), wait)
        try:
            self.store.save_job(PENDING, j)
        except OSError as e:
            self.log("cannot save retry state for %s: %s" % (j.id, e))
        self._count("retries")
        self.log("retry     %-14s -> %-8s attempt %d failed (%s), next in %s" % (
            j.idempotency_key, j.target, j.attempts, err, format_duration(round_ms(wait))))

    def _post(self, j):
        """Send the job once. Return (permanent, retry_after_ns, error_text or None).

        permanent=True means a retry cannot help.
        """
        self._count("attempts")
        ts = self.targets.get(j.target)
        if ts is None:
            return True, 0, 'target "%s" is not configured' % j.target
        u = urlsplit(ts.t.url)
        headers = {
            "Content-Type": "application/json", "Idempotency-Key": j.idempotency_key,
            "X-Relay-Event-Id": j.event_id, "X-Relay-Attempt": str(j.attempts + 1),
        }
        if ts.t.secret:
            # Sign at send time, so every retry carries a fresh timestamp.
            sign.apply(headers, ts.t.secret, j.payload, time.time())
        cls = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
        timeout = ts.timeout(self.cfg.timeout) / SECOND
        conn = None
        try:
            conn = cls(u.hostname, u.port, timeout=timeout)
            with self._conn_lock:
                self._conns.add(conn)
            if self._cancelled.is_set():
                raise OSError("request canceled")
            target = (u.path or "/") + ("?" + u.query if u.query else "")
            conn.request("POST", target, body=j.payload, headers=headers)
            resp = conn.getresponse()
            resp.read(64 << 10)
            code = resp.status
            ra = parse_retry_after(resp.getheader("Retry-After")) if code in (429, 503) else 0
        except Exception as e:  # network errors, and a socket closed by shutdown
            return False, 0, str(e) or e.__class__.__name__
        finally:
            if conn is not None:
                with self._conn_lock:
                    self._conns.discard(conn)
                conn.close()
        if 200 <= code < 300:
            return False, 0, None
        if code in (408, 429) or code >= 500:
            return False, ra, "HTTP %d" % code
        return True, 0, "HTTP %d (not retryable)" % code

    # ---- dead letters

    def dead_letters(self):
        """Return the jobs in the dead-letter store."""
        with self.mu:
            return self.store.load_jobs(DEAD)

    def replay(self, ids=None):
        """Move dead jobs back to pending with a fresh attempt count.

        No IDs (or an empty list) means all dead jobs. Return how many moved.
        """
        if self.draining:
            raise ShuttingDown()
        want = set(ids or [])
        n = 0
        with self.mu:
            try:
                for j in self.store.load_jobs(DEAD):
                    if want and j.id not in want:
                        continue
                    j.attempts, j.last_error, j.next_attempt_at = 0, "", now_utc()
                    self.store.move_job(j, DEAD, PENDING)
                    self.pending[j.id] = j
                    self.dead_count -= 1
                    n += 1
            finally:
                self._count("replayed", n)
        self._wake.set()
        return n

    def delete_dead(self, job_id):
        """Remove one job from the dead-letter store. Return False when no dead job has this ID."""
        if not JOB_ID.fullmatch(job_id):
            return False  # the check keeps an ID from a URL inside the dead directory
        with self.mu:
            if not self.store.has_job(DEAD, job_id):
                return False
            self.store.delete_job(DEAD, job_id)
            self.dead_count -= 1
            self._count("dead_purged")
            return True

    def purge_dead(self, older_than_ns):
        """Remove the dead jobs created more than `older_than_ns` ago. Return how many.

        Pending jobs are not touched.
        """
        if older_than_ns < 0:
            raise ValueError("older_than must not be negative")
        n = 0
        with self.mu:
            cutoff = add_ns(now_utc(), -older_than_ns)
            try:
                for j in self.store.load_jobs(DEAD):
                    if not j.created_at < cutoff:
                        continue
                    self.store.delete_job(DEAD, j.id)
                    self.dead_count -= 1
                    n += 1
            finally:
                self._count("dead_purged", n)
        return n

    # ---- admin views

    def snapshot(self):
        """Return the current counters and queue sizes."""
        with self.mu:
            pending, dead = len(self.pending), self.dead_count
            unknown = sum(1 for j in self.pending.values() if j.target not in self.targets)
        with self._count_lock:
            c = dict(self._counts)
        return Stats(pending=pending, dead=dead, unknown_target=unknown, **c)

    def target_status(self):
        """Return the status of every target, sorted by name."""
        out = []
        with self.mu:
            for name in self.names:
                ts = self.targets[name]
                t = ts.t
                st = TargetStatus(
                    name=t.name, url=t.url, event_types=list(t.event_types) or ["*"], signed=t.secret != "",
                    max_concurrent=t.max_concurrent, rate_per_sec=t.rate_per_sec,
                    burst=int(ts.bucket.burst) if ts.bucket is not None else t.burst,
                    in_flight=ts.active, breaker="off", breaker_opens=0,
                    timeout=ts.timeout(self.cfg.timeout), max_attempts=ts.max_attempts(self.cfg.max_attempts))
                if ts.breaker is not None:
                    st.breaker, st.breaker_opens = ts.breaker.state, ts.breaker.opens
                out.append(st)
        return out

    def _collect(self, state, keep, with_payload):
        """Return views of the jobs in the given state ("pending", "dead", "all") that pass keep."""
        rows = []
        with self.mu:
            if state in ("pending", "all"):
                for jid, j in self.pending.items():
                    if keep(j):
                        rows.append((j, "pending", jid in self.inflight))
            if state in ("dead", "all"):
                for j in self.store.load_jobs(DEAD):
                    if keep(j):
                        rows.append((j, "dead", False))
        rows.sort(key=lambda r: (r[0].created_at, r[0].id))
        return [job_view(j, st, fl, with_payload) for j, st, fl in rows]

    def list_jobs(self, state, target, limit):
        """List pending and dead jobs without payloads. Return (views, total).

        A limit of zero means 100. The largest limit is 1000.
        """
        limit = min(limit if limit > 0 else 100, 1000)
        views = self._collect(state, lambda j: target == "" or j.target == target, False)
        return views[:limit], len(views)

    def find_jobs(self, ident):
        """Return every pending or dead job whose job ID or event ID equals ident, with payloads."""
        return self._collect("all", lambda j: j.id == ident or j.event_id == ident, True)


def job_view(j, state, in_flight, with_payload):
    """A job as the admin API shows it. The payload comes last and only when asked for."""
    d = j.to_dict()
    payload = d.pop("payload")
    d["state"] = state
    d["in_flight"] = in_flight
    if with_payload:
        d["payload"] = payload
    return d
