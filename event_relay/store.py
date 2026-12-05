"""File-backed job store.

A job is one JSON file. Its directory is its state: pending, dead. A third
directory, seen, holds one marker per accepted key. Every write goes to a
temp file first and then renames it, so a crash never leaves a half-written file.
"""
import json
import os
import tempfile
import time
from dataclasses import dataclass

from .gotime import ZERO_TIME, format_time, now_utc, parse_time

PENDING = "pending"
DEAD = "dead"
SEEN = "seen"


@dataclass
class Job:
    """One delivery of one event to one target."""
    id: str
    event_id: str
    idempotency_key: str
    target: str
    payload: bytes
    next_attempt_at: object
    created_at: object
    attempts: int = 0
    last_error: str = ""

    def payload_value(self):
        return json.loads(self.payload)

    def to_dict(self):
        """The job as the JSON files and the API show it (key order of the original)."""
        d = {
            "id": self.id, "event_id": self.event_id, "idempotency_key": self.idempotency_key,
            "target": self.target, "payload": self.payload_value(), "attempts": self.attempts,
            "next_attempt_at": format_time(self.next_attempt_at),
        }
        if self.last_error:
            d["last_error"] = self.last_error
        d["created_at"] = format_time(self.created_at)
        return d

    @staticmethod
    def from_dict(d):
        return Job(
            id=d["id"], event_id=d["event_id"], idempotency_key=d["idempotency_key"], target=d["target"],
            payload=dumps(d["payload"]).encode(), attempts=d.get("attempts", 0),
            next_attempt_at=parse_time(d["next_attempt_at"]) if d.get("next_attempt_at") else ZERO_TIME,
            last_error=d.get("last_error", ""),
            created_at=parse_time(d["created_at"]) if d.get("created_at") else ZERO_TIME,
        )


def dumps(obj):
    """Compact JSON text."""
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


class Store:
    def __init__(self, directory):
        """Create the state directories and remove temp files that a crash left."""
        self.dir = directory
        for sub in (PENDING, DEAD, SEEN):
            p = os.path.join(directory, sub)
            os.makedirs(p, exist_ok=True)
            for name in os.listdir(p):
                if name.endswith(".tmp"):
                    _remove_quiet(os.path.join(p, name))

    def path(self, state, name):
        return os.path.join(self.dir, state, name)

    def _write_atomic(self, state, name, data):
        fd, tmp = tempfile.mkstemp(dir=os.path.join(self.dir, state), prefix=name + ".", suffix=".tmp")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            for attempt in range(5):  # Windows can refuse a rename while a reader has the file open
                try:
                    os.replace(tmp, self.path(state, name))
                    return
                except PermissionError:
                    if attempt == 4:
                        raise
                    time.sleep(0.01)
        except BaseException:
            _remove_quiet(tmp)
            raise

    def save_job(self, state, job):
        self._write_atomic(state, job.id + ".json", dumps(job.to_dict()).encode())

    def delete_job(self, state, job_id):
        """Remove the job file. A missing file is not an error."""
        try:
            os.remove(self.path(state, job_id + ".json"))
        except FileNotFoundError:
            pass

    def move_job(self, job, src, dst):
        """Write the job to the new state, then remove the old file."""
        self.save_job(dst, job)
        self.delete_job(src, job.id)

    def has_job(self, state, job_id):
        return os.path.exists(self.path(state, job_id + ".json"))

    def load_jobs(self, state):
        """Read all jobs in a state, oldest first."""
        jobs = []
        for name in os.listdir(os.path.join(self.dir, state)):
            if not name.endswith(".json"):
                continue
            full = self.path(state, name)
            if os.path.isdir(full):
                continue
            for attempt in range(5):
                try:
                    with open(full, "rb") as f:
                        data = f.read()
                    break
                except PermissionError:
                    if attempt == 4:
                        raise
                    time.sleep(0.01)
            try:
                jobs.append(Job.from_dict(json.loads(data)))
            except (ValueError, KeyError) as e:
                raise ValueError("%s/%s: %s" % (state, name, e)) from None
        jobs.sort(key=lambda j: (j.created_at, j.id))
        return jobs

    def seen(self, event_id):
        return os.path.exists(self.path(SEEN, event_id))

    def mark_seen(self, event_id):
        self._write_atomic(SEEN, event_id, format_time(now_utc()).encode())

    def prune_seen(self, before_epoch):
        """Remove the seen markers whose modification time is before the given time.

        Return how many were removed.
        """
        n = 0
        d = os.path.join(self.dir, SEEN)
        for name in os.listdir(d):
            if name.endswith(".tmp"):
                continue
            full = os.path.join(d, name)
            try:
                if os.path.isdir(full) or os.stat(full).st_mtime >= before_epoch:
                    continue
                os.remove(full)
            except FileNotFoundError:
                continue  # a missing file needs no prune
            n += 1
        return n


def _remove_quiet(path):
    try:
        os.remove(path)
    except OSError:
        pass
