# event-relay-py

[![ci](https://github.com/andrew-myers-collab/event-relay-py/actions/workflows/ci.yml/badge.svg)](https://github.com/andrew-myers-collab/event-relay-py/actions/workflows/ci.yml)

A small integration relay in Python, standard library only. It is a port of `event-relay-go`. Systems that
emit events (for example a warehouse system that posts "shipment created") often call downstream systems
directly. When a downstream system is slow or down, events get lost or sent twice. This relay sits between
them. It accepts JSON events over HTTP, writes them to a file-backed queue before it answers, and delivers
each event to every configured HTTP target. It sends an idempotency key with every delivery, retries with
exponential backoff and jitter, moves events that cannot be delivered to a dead-letter store, and lets an
operator replay them. It survives a crash or restart without losing accepted events. Each target can have
its own routing rules, request signature, circuit breaker, and concurrency and rate limits, and an operator
can inspect pending and dead events over HTTP.

The port keeps the rules, rule texts, HTTP API, metric names, JSON field order and demo checks of the
original, so a reader can compare the two. It is a teaching and portfolio project, not a hardened service.

## Quick start (30 seconds)

Requires Python 3.12 or later. No packages to install.

```sh
python -m event_relay demo                          # one-command demo with flaky fake receivers
python -m unittest discover -s tests -t .           # delivery, retry, dedup, dead letter, golden files
```

Run the service against your own targets:

```sh
python -m event_relay relay --addr :8080 --data ./data \
  --target wms=http://localhost:9001/events \
  --target billing=http://localhost:9002/in

curl -X POST localhost:8080/events -H "Idempotency-Key: DEMO-SHP-1001" \
  -d '{"event_type":"shipment.created","sku":"DEMO-1001","qty":12}'
curl localhost:8080/metrics
curl localhost:8080/dead
curl -X POST localhost:8080/dead/replay            # all, or -d '{"ids":["<job id>"]}'
curl 'localhost:8080/admin/events?state=pending'   # pending and dead jobs
```

Or read the targets and their settings from a JSON file (see "Config file"):

```sh
python -m event_relay relay --addr :8080 --data ./data --config targets.json
```

`samples/demo_targets.json` is an example. Its URLs are placeholders (`http://RECEIVER-A/...`); the demo
replaces them with the addresses of its fake receivers.

Options also work with a single dash, as in the original (`-addr :8080`).
Exit codes: 0 = ok, 1 = a run failed (bad config file, bad target, failed demo check), 2 = usage error.

## Sample output

Real output of `python -m event_relay demo` on Windows with Python 3.14. Nine of the twelve latency
bucket lines of part 12 are left out for length. Retry delays, the order of the log lines and the latency
values change from run to run. The numbers that the demo checks do not change.

```text
== fake receiver fails 40% of requests with 503 and rejects DEMO-BAD-SKU with 422
== 1. post synthetic shipment events (the first one twice)
POST /events DEMO-SHP-1001  -> 202 {"duplicate":false,"event_id":"3a76ce30c8ae6abc3a0c0c3cabc8a57e","targets":2}
  delivered DEMO-SHP-1001  -> wms      attempt 1
  delivered DEMO-SHP-1001  -> billing  attempt 1
POST /events DEMO-SHP-1002  -> 202 {"duplicate":false,"event_id":"c3e79071034708c2362e455299ca9db7","targets":2}
  delivered DEMO-SHP-1002  -> billing  attempt 1
  retry     DEMO-SHP-1002  -> wms      attempt 1 failed (HTTP 503), next in 48ms
POST /events DEMO-SHP-1003  -> 202 {"duplicate":false,"event_id":"eb1cff3c1e5e362f5dd02aa47509ca2d","targets":2}
  delivered DEMO-SHP-1003  -> billing  attempt 1
  delivered DEMO-SHP-1003  -> wms      attempt 1
POST /events DEMO-SHP-1004  -> 202 {"duplicate":false,"event_id":"386ae5497c193639e222b053bb4cdfe7","targets":2}
  retry     DEMO-SHP-1004  -> billing  attempt 1 failed (HTTP 503), next in 28ms
  DEAD      DEMO-SHP-1004  -> wms      after 1 attempt(s): HTTP 422 (not retryable)
POST /events DEMO-SHP-1005  -> 202 {"duplicate":false,"event_id":"b57c21f9260ebf4169996bfec4490a44","targets":2}
  delivered DEMO-SHP-1005  -> wms      attempt 1
  delivered DEMO-SHP-1005  -> billing  attempt 1
POST /events DEMO-SHP-1006  -> 202 {"duplicate":false,"event_id":"93f1d78443a771b06589d9394721e73f","targets":2}
  delivered DEMO-SHP-1006  -> billing  attempt 1
POST /events DEMO-SHP-1001  -> 200 {"duplicate":true,"event_id":"3a76ce30c8ae6abc3a0c0c3cabc8a57e","targets":2}
== 2. relay delivers to targets wms and billing
  retry     DEMO-SHP-1002  -> wms      attempt 2 failed (HTTP 503), next in 67ms
  retry     DEMO-SHP-1004  -> billing  attempt 2 failed (HTTP 503), next in 95ms
  delivered DEMO-SHP-1006  -> wms      attempt 1
  delivered DEMO-SHP-1002  -> wms      attempt 3
  retry     DEMO-SHP-1004  -> billing  attempt 3 failed (HTTP 503), next in 108ms
  DEAD      DEMO-SHP-1004  -> billing  after 4 attempt(s): HTTP 422 (not retryable)
== delivered 10, retries 5, dead letters 2
== 3. dead-letter store
dead DEMO-SHP-1004 -> billing: HTTP 422 (not retryable)
dead DEMO-SHP-1004 -> wms: HTTP 422 (not retryable)
== 4. fix the receiver (accept the SKU) and replay the dead letters
POST /dead/replay -> 200 {"replayed":2}
  delivered DEMO-SHP-1004  -> wms      attempt 1
  retry     DEMO-SHP-1004  -> billing  attempt 1 failed (HTTP 503), next in 44ms
  retry     DEMO-SHP-1004  -> billing  attempt 2 failed (HTTP 503), next in 95ms
  retry     DEMO-SHP-1004  -> billing  attempt 3 failed (HTTP 503), next in 170ms
  delivered DEMO-SHP-1004  -> billing  attempt 4
== 5. /metrics
relay_events_received_total 6
relay_events_duplicate_total 1
relay_delivery_attempts_total 22
relay_deliveries_succeeded_total 12
relay_delivery_retries_total 8
relay_dead_lettered_total 2
relay_replayed_total 2
relay_events_unrouted_total 0
relay_recovered_on_start 0
relay_queue_pending 0
relay_queue_dead 0
relay_delivery_latency_seconds_sum{target="billing"} 0.044448
relay_delivery_latency_seconds_count{target="billing"} 13
relay_delivery_latency_seconds_sum{target="wms"} 0.035226
relay_delivery_latency_seconds_count{target="wms"} 9
== receiver saw 22 requests: 8 outages, 2 rejects, 12 unique deliveries, 0 duplicates
== OK: all 6 shipment events reached both targets; the duplicate post was dropped
== 6. second relay, with 4 targets read from a JSON config file
  wms      types=[shipment.*] signed=true max_concurrent=2 rate=0/s breaker_after=0
  billing  types=[shipment.shipped] signed=false max_concurrent=0 rate=0/s breaker_after=0
  audit    types=[] signed=false max_concurrent=0 rate=20/s breaker_after=0
  legacy   types=[] signed=false max_concurrent=1 rate=0/s breaker_after=3
== 7. post the six shipment events and one inventory event; routing picks the targets
POST /events DEMO-SHP-1001  shipment.created   -> 202, routed to 3 target(s)
POST /events DEMO-SHP-1002  shipment.created   -> 202, routed to 3 target(s)
POST /events DEMO-SHP-1003  shipment.packed    -> 202, routed to 3 target(s)
  BREAKER   target legacy open after 3 failures in a row; calls pause for 400ms
POST /events DEMO-SHP-1004  shipment.created   -> 202, routed to 3 target(s)
  DEAD      DEMO-SHP-1004  -> wms      after 1 attempt(s): HTTP 422 (not retryable)
POST /events DEMO-SHP-1005  shipment.shipped   -> 202, routed to 4 target(s)
POST /events DEMO-SHP-1006  shipment.shipped   -> 202, routed to 4 target(s)
  DEAD      DEMO-SHP-1004  -> audit    after 1 attempt(s): HTTP 422 (not retryable)
POST /events DEMO-INV-2001  inventory.adjusted -> 202, routed to 2 target(s)
== 8. receiver B is down: the circuit breaker for target legacy opens and holds its calls
legacy breaker is open after 3 failed calls
calls to legacy in the next 100ms of the 400ms cooldown: 0
== 9. admin endpoints: jobs for target legacy that wait for the breaker
GET /admin/events?state=pending&target=legacy -> 7 job(s)
  pending 3a76ce30c8ae6abc3a0c0c3cabc8a57e__legacy attempts=1 last_error="HTTP 503"
  pending c3e79071034708c2362e455299ca9db7__legacy attempts=1 last_error="HTTP 503"
  pending eb1cff3c1e5e362f5dd02aa47509ca2d__legacy attempts=1 last_error="HTTP 503"
  pending 386ae5497c193639e222b053bb4cdfe7__legacy attempts=0 last_error=""
  pending b57c21f9260ebf4169996bfec4490a44__legacy attempts=0 last_error=""
  pending 93f1d78443a771b06589d9394721e73f__legacy attempts=0 last_error=""
  pending 66aa669aa5c069abbca8f9720919632f__legacy attempts=0 last_error=""
GET /admin/events/3a76ce30c8ae6abc3a0c0c3cabc8a57e__legacy
  state=pending payload={"carrier":"DEMO-CARRIER-A","customer":"Acme Distribution","event_id":"DEMO-SHP-1001","event_type":"shipment.created","lines":[{"qty":12,"sku":"DEMO-1001"}],"warehouse":"WH-DEMO-01"}
== 10. receiver B recovers: the breaker sends one probe, closes, and the held jobs go out
== 11. admin endpoints: dead jobs and target status
GET /admin/events?state=dead -> 2 job(s)
  dead 386ae5497c193639e222b053bb4cdfe7__audit: HTTP 422 (not retryable)
  dead 386ae5497c193639e222b053bb4cdfe7__wms: HTTP 422 (not retryable)
  target audit    breaker=off       opens=0 in_flight=0
  target billing  breaker=off       opens=0 in_flight=0
  target legacy   breaker=closed    opens=1 in_flight=0
  target wms      breaker=off       opens=0 in_flight=0
== 12. /metrics: latency histogram for target wms, and breaker lines
relay_breaker_state{target="legacy"} 0
relay_breaker_opens_total{target="legacy"} 1
relay_delivery_latency_seconds_bucket{target="wms",le="0.005"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="0.01"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="+Inf"} 6
relay_delivery_latency_seconds_sum{target="wms"} 0.023639
relay_delivery_latency_seconds_count{target="wms"} 6
== receiver A: 15 requests, 13 unique deliveries, 6 signed requests verified, 0 bad signatures
== receiver B: 10 requests, 3 outages, 7 unique deliveries
== OK: routing, signatures, limits, breaker and admin endpoints worked as expected
== 13. dead-letter purge: delete one dead job by ID, then purge the rest by age
DELETE /dead/386ae5497c193639e222b053bb4cdfe7__audit -> 200 {"deleted":1}
POST /dead/purge {"older_than":"0s"} -> 200 {"deleted":1}
relay_dead_purged_total 2
== OK: the dead-letter store is empty
```

The demo does this, in order:

1. Starts a fake receiver that fails 40% of requests with HTTP 503 and rejects `DEMO-BAD-SKU` with HTTP 422.
2. Posts six synthetic shipment events from `samples/sample_shipments.json`, plus one duplicate.
3. Prints each delivery, retry (with the backoff delay) and dead letter as it happens.
4. Lists the dead-letter store, "fixes" the receiver, and replays the dead letters.
5. Prints `/metrics` and checks that every event reached both targets exactly once.

Then a second relay runs with four targets that come from `samples/demo_targets.json`:

6. Loads the config file and prints the settings of each target.
7. Posts the six shipment events and one inventory event. Routing sends each event only to the targets that
   want it, and the demo checks the count for every event.
8. Takes the `legacy` receiver down. Its circuit breaker opens after three failures and holds the calls.
9. Lists the pending `legacy` jobs and inspects one, with the admin endpoints.
10. Brings the receiver back. The breaker sends one probe, closes, and the held jobs go out.
11. Lists the dead jobs (one SKU is rejected) and the target status.
12. Prints the latency histogram for `wms` and the breaker lines from `/metrics`, then checks that every
    receiver counted the expected unique deliveries and that every signature was valid.
13. Deletes one dead job with `DELETE /dead/{id}`, purges the other with `POST /dead/purge`
    (`{"older_than":"0s"}`), prints `relay_dead_purged_total`, and checks that the dead-letter store is empty.

The demo exits 0 when every check passes and 1 when one fails.

## HTTP API

| Method and path             | Token  | Purpose                                                                 |
|-----------------------------|--------|-------------------------------------------------------------------------|
| `POST /events`              | ingest | Store a JSON object. Key from `Idempotency-Key` header or `event_id`. 202 = new, 200 = duplicate. `targets` in the answer is the number of targets that take the event. |
| `GET /dead`                 | admin  | List dead-letter jobs with their last error.                            |
| `POST /dead/replay`         | admin  | Move dead jobs back to the queue. Body `{"ids":[...]}` or empty for all. |
| `DELETE /dead/{id}`         | admin  | Delete one dead job. Answers `{"deleted":1}`, or 404 when no dead job has this ID. |
| `POST /dead/purge`          | admin  | Delete dead jobs older than a duration. Body `{"older_than":"72h"}`. Answers `{"deleted":N}`. |
| `GET /admin/events`         | admin  | List pending and dead jobs. Query: `state=pending\|dead\|all`, `target=`, `limit=`. |
| `GET /admin/events/{id}`    | admin  | Show one job, or all jobs of one event, with payloads.                  |
| `GET /admin/targets`        | admin  | Show each target's settings, in-flight count and circuit breaker state. |
| `GET /metrics`              | none   | Prometheus text format counters, gauges and the latency histogram.      |
| `GET /healthz`              | none   | 200 with queue sizes; 503 while shutting down.                          |

The Token column applies only when that token is set. With no token set, every path is open.
Each delivery is a `POST` to the target with the original body and these headers: `Idempotency-Key`,
`X-Relay-Event-Id`, `X-Relay-Attempt`. A target with a secret also gets `X-Relay-Timestamp` and
`X-Relay-Signature` (`sha256=` and the hex HMAC-SHA256 of `<timestamp>.<raw body>`). The relay signs at send
time, so a retry has a new timestamp. `event_relay.sign.verify` checks a request.

With `--admin-token` or `--ingest-token` set, the guarded paths need `Authorization: Bearer <token>`. A
missing or wrong token gets 401, the header `WWW-Authenticate: Bearer` and the body `{"error":"unauthorized"}`.
`/healthz` and `/metrics` stay open. The compare uses `hmac.compare_digest` on SHA-256 sums of both values.
The token travels in clear text over plain HTTP, so use TLS in front of the relay when the network is not trusted.

## Config file

`--config targets.json` adds targets to the ones given with `--target`. Only `name` and `url` are required.
An unknown field is an error, so a typo cannot turn a limit off.

```json
{
  "event_type_field": "meta.type",
  "targets": [
    {
      "name": "wms",
      "url": "https://wms.example.test/events",
      "secret": "demo-secret-not-real",
      "event_types": ["shipment.*"],
      "max_concurrent": 2,
      "rate_per_sec": 10,
      "burst": 5,
      "breaker_failures": 5,
      "breaker_cooldown": "30s",
      "timeout": "5s",
      "max_attempts": 4
    }
  ]
}
```

| Field              | Meaning                                                                      |
|--------------------|------------------------------------------------------------------------------|
| `secret`           | Turns on request signing for this target.                                    |
| `secret_env`       | Name of an environment variable that holds the secret. Use it in place of `secret`, not with it. |
| `event_types`      | Routing rules: `a.b`, `a.*` or `*`. Empty means every event.                 |
| `max_concurrent`   | Most requests in flight to this target. 0 = no cap.                          |
| `rate_per_sec`     | Most requests per second. 0 = no cap.                                        |
| `burst`            | Token bucket size. Default is `rate_per_sec` rounded up. Needs `rate_per_sec`. |
| `breaker_failures` | Failures in a row that open the circuit breaker. 0 = no breaker.             |
| `breaker_cooldown` | Time the breaker stays open, as a string such as `"30s"`. Default 30s.        |
| `timeout`          | Request timeout for this target, as a string such as `"5s"`. 0 = the `--timeout` value. |
| `max_attempts`     | Attempts before dead letter for this target. 0 = the `--max-attempts` value. |
| `event_type_field` | Top level, not per target. Dotted path of the event type, such as `"meta.type"`. Default `event_type`. |

A `secret` sits in the file as plain text. To keep it out of the file, use `secret_env`. These are errors, and
the relay does not start: both `secret` and `secret_env` on one target, or a variable that is not set or is empty.
The error names the variable, never a value. The secret never shows in `/admin/targets`.

## Service options

| Option                      | Default | Meaning                                                              |
|-----------------------------|---------|----------------------------------------------------------------------|
| `--addr`                    | `:8080` | Listen address.                                                      |
| `--data`                    | `data`  | Queue directory.                                                     |
| `--target name=url`         |         | A delivery target. Repeat for more.                                  |
| `--config FILE`             |         | JSON file with targets and their settings (adds to `--target`).      |
| `--workers`                 | 4       | Parallel deliveries.                                                 |
| `--max-attempts`            | 8       | Attempts before dead letter.                                         |
| `--base-backoff`            | 500ms   | First retry delay.                                                   |
| `--max-backoff`             | 30s     | Retry delay cap.                                                     |
| `--timeout`                 | 10s     | Per-request timeout.                                                 |
| `--grace`                   | 15s     | Shutdown grace period.                                               |
| `--seen-ttl`                | 0       | Remove `seen/` markers older than this, such as `168h`. 0 = keep forever. |
| `--admin-token`             | empty   | Bearer token for `/admin/*`, `/dead` and `/dead/*`. Env `RELAY_ADMIN_TOKEN` when empty. |
| `--ingest-token`            | empty   | Bearer token for `POST /events`. Env `RELAY_INGEST_TOKEN` when empty. |

Durations use the Go text form (`250ms`, `30s`, `1h30m`). `python -m event_relay demo` takes `--fail-rate`
(default 0.4) and `--seed` (default 7).

## Behavior

- **Routing.** A target takes an event when the `event_type` string matches one of its `event_types`: an exact
  type, a prefix such as `shipment.*` (it does not match `shipment`), or `*`. A target without rules takes every
  event. One job is written per matching target. An event that no target takes is marked as seen and counted in
  `relay_events_unrouted_total`. With `event_type_field` set (for example `meta.type`), the relay walks the dotted
  path through JSON objects; a missing key, a step that is not an object, or a non-string value gives the event no
  type. An empty path part, such as `meta..type`, is a config error.
- **Retries.** 2xx = done. 408, 429, 5xx and network errors = retry. Other 4xx = dead letter at once. Delay =
  `base * 2^(attempt-1)`, capped, with "equal jitter" (half fixed, half random). A `Retry-After` in whole seconds on
  429 or 503 can make the delay longer, up to `--max-backoff`. A date, a negative or a fractional value is ignored.
- **Circuit breaker.** With `breaker_failures: N`, a target's breaker opens after N failed calls in a row (network
  error, timeout, 408, 429, 5xx). While it is open, no call goes out and the jobs wait without using up attempts.
  After the cooldown one probe goes out (half-open). A 4xx answer such as 422 counts as a healthy target.
- **Limits.** `max_concurrent` caps calls in flight. `rate_per_sec` and `burst` set a token bucket. A job that waits
  for a limit stays pending and keeps its attempt count. Older jobs go first.
- **Seen markers.** `--seen-ttl` removes a marker when its file modification time is older than the TTL, once at
  start and then once an hour. A key whose marker was removed is accepted again as a new event.
- **Unknown targets.** Pending jobs for a target that is no longer configured go to the dead-letter store when due.
  At start the relay logs one `WARNING` line per unknown name, and `relay_jobs_unknown_target` shows the total.
- **Dead letters.** `DELETE /dead/{id}` and `POST /dead/purge` delete from `dead/` only. A deleted job cannot be
  replayed, and its seen marker stays.

## Metrics

| Metric                              | Type      | Meaning                                                   |
|-------------------------------------|-----------|-----------------------------------------------------------|
| `relay_events_received_total`       | counter   | Events accepted (not counting duplicates).                |
| `relay_events_duplicate_total`      | counter   | Events dropped because the idempotency key was seen.      |
| `relay_delivery_attempts_total`     | counter   | HTTP delivery attempts.                                   |
| `relay_deliveries_succeeded_total`  | counter   | Jobs delivered with a 2xx response.                       |
| `relay_delivery_retries_total`      | counter   | Failed attempts scheduled for retry.                      |
| `relay_dead_lettered_total`         | counter   | Jobs moved to the dead-letter store.                      |
| `relay_replayed_total`              | counter   | Dead jobs moved back to pending.                          |
| `relay_events_unrouted_total`       | counter   | Events that no target accepted by its routing rules.      |
| `relay_recovered_on_start`          | gauge     | Pending jobs loaded from disk at start.                   |
| `relay_queue_pending`               | gauge     | Jobs waiting for delivery.                                |
| `relay_queue_dead`                  | gauge     | Jobs in the dead-letter store.                            |
| `relay_seen_pruned_total`           | counter   | Seen markers removed because they were older than the seen TTL. |
| `relay_jobs_unknown_target`         | gauge     | Pending jobs whose target is not configured.              |
| `relay_dead_purged_total`           | counter   | Dead jobs deleted by `DELETE /dead/{id}` or `POST /dead/purge`. |
| `relay_breaker_state`               | gauge     | Per target with a breaker: 0 closed, 1 open, 2 half-open. |
| `relay_breaker_opens_total`         | counter   | Per target with a breaker: times the breaker opened.      |
| `relay_delivery_latency_seconds`    | histogram | Per target: duration of delivery attempts (buckets 0.005 to 10 s). |

## Design notes

- **One file per job.** An event becomes one job per target. A job is a JSON file, and its directory is its state:
  `pending/`, `dead/`. Delivered jobs are deleted. Every write goes to a temp file, is synced, then renamed, so a
  crash never leaves a half-written job. Temp files left by a crash are removed at start.
- **Deduplication.** The event ID is the first 16 bytes of the SHA-256 of the idempotency key, as hex. A marker in
  `seen/` records each accepted key, so duplicates are dropped even after a restart.
- **At-least-once delivery.** If the relay crashes after a target accepts a job but before the file is deleted, the
  job goes out again after restart. Targets must use the `Idempotency-Key` header to drop repeats.
- **Threads, not goroutines.** One scheduler thread picks due jobs from an in-memory index, oldest first, and puts
  them on a queue. A pool of worker threads takes them. The per-target limits are applied in the same step, behind
  one lock. The HTTP API is `http.server` with one thread per request.
- **Graceful shutdown.** `Relay.shutdown(timeout)` stops intake, lets open deliveries finish, and gives back jobs that
  no worker has started. If the grace period ends first, it closes the open sockets and raises `TimeoutError`. Those
  jobs stay in `pending/` and no attempt is counted.
- **Durations are integer nanoseconds** inside the library, so the backoff arithmetic is exact and equal to the original.

Layout:

```
event_relay/     the package: relay.py (queue, scheduler, delivery), store.py, config.py, limits.py,
                 metrics.py, sign.py, api.py (HTTP), flaky.py (fake receiver), demo.py, cli.py
samples/         synthetic demo events and the demo target config (copied from the original)
golden/          expected values taken from the original (see golden/README.md)
tests/           unittest tests (unit, HTTP API, golden, command line, demo)
```

## Differences from the original

The original is `event-relay-go`. Rules, rule texts, rounding, metric names, JSON field order, HTTP status codes
and exit codes are the same. These items differ, or were not ported:

- **Language idiom.** Threads and `queue.SimpleQueue` replace goroutines and channels. `http.server` and
  `http.client` replace `net/http`. Names are snake_case. Go `context` cancellation becomes closing the open sockets.
- **Commands.** `go run ./cmd/relay` is `python -m event_relay relay`. `go run ./cmd/demo` is
  `python -m event_relay demo`. Options take `--name` and also `-name`. The demo reads `samples/*.json` at run time
  instead of embedding them. The original has no exit-code table; its demo exits 1 on a failed check, and so does this.
- **Fake receiver failure pattern.** The original draws from one shared random stream. The port draws a repeatable
  number from the seed, the path, the key and the attempt number. So the demo shows other retry counts than the
  original README, and the pattern does not depend on thread timing. The checked totals are the same.
- **Payload text after a restart.** A job file holds the payload as parsed JSON. After a restart, the relay sends it
  as compact JSON text. Key order is kept, but number text such as `1.50` can become `1.5`. The first delivery sends
  the exact received bytes.
- **Timestamps** in job files have microsecond precision (the original has nanoseconds). `created_at` of two events
  is always in arrival order, even on a coarse clock.
- **Timeout.** The per-request timeout is a socket timeout (connect and each read), not a limit on the whole request.
- **Redirects.** The port does not follow redirects. A 3xx answer is a permanent failure ("HTTP 302 (not retryable)").
- **Network error text.** The `last_error` text of a network failure is the Python exception text, not the Go text.
  The `HTTP <code>` texts are the same.
- **HTTP server.** One request per connection (HTTP/1.0 style). A request body without `Content-Length` (chunked) is
  not read. JSON output does not escape `<`, `>` and `&` as the Go encoder does.
- **Not ported:** the Go unit tests (new Python tests replace them), `go vet`, and the CI badge. The original has no
  HTML or SVG output, so nothing in that group was left out.
- **Golden files** come from the README and the committed tests of the original, not from a fresh run, because the
  original cannot run on the build machine (see `golden/README.md`).

## Limits

- Single process. Two relays must not share one data directory.
- One file per job suits thousands of queued jobs, not millions. The scheduler scans the in-memory index on each tick.
- No ordering guarantee between events. Retries can deliver a later event first.
- Authentication is one shared bearer token per role (admin, ingest). There are no users, scopes or token rotation
  without a restart, and the relay has no TLS of its own.
- Targets are read at start. A change needs a restart. Old jobs for a removed target name fail to the dead-letter store.
- Breaker, bucket and in-flight state are in memory. A restart resets them.
- Limits apply per relay process, not across several relays.
- `/admin/events` reads the dead-letter directory from disk on each call. It suits thousands of jobs.
- Secrets come from the config file or from environment variables. There is no secret store support.
- Python threads share one interpreter lock. The relay is for demonstration and light load.
- This is a portfolio project. It is not a hardened or load-tested service.

All data is synthetic. Names such as "Acme Distribution", "WH-DEMO-01" and "DEMO-1001" are invented.

## License

MIT. See `LICENSE`.
