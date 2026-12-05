# Golden files

The original, `event-relay-go`, cannot run on the build machine (the operating system blocks new Go
programs, so neither `go run` nor `go test` starts). So these cases do not come from a fresh run of the
original. They come from output that is committed in the original repository:

- `case1_retry_dead_replay.json`: README sample output, demo parts 1 to 5 (retry, dead letter, replay, metrics).
- `case2_routing_breaker_admin.json`: README sample output, demo parts 6 to 12 (config file, routing,
  signatures, circuit breaker, admin endpoints, latency histogram).
- `case3_known_answers.json`: edge cases and known answers from the committed tests of the original
  (HMAC known answer, histogram counts, backoff, Retry-After table, orphan warning text) and the
  event IDs that the README prints.

Only values that do not depend on timing are kept. The README sample has retry delays, attempt counts and
latency sums that change from run to run. They are not golden values. No expected value is invented.
`tests/test_golden.py` runs each case against the port and compares the result with the file.
Input data is synthetic.
