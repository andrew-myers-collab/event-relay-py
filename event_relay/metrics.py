"""Latency histogram in Prometheus text format."""
import threading
from bisect import bisect_left

# Upper bounds in seconds. A value goes into the first bucket whose bound is >= the value.
LATENCY_BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10]


class Histogram:
    def __init__(self):
        self._lock = threading.Lock()
        self._counts = [0] * (len(LATENCY_BUCKETS) + 1)  # one per bound, plus +Inf
        self._sum_ns = 0

    def observe(self, ns):
        """Count one duration given in nanoseconds."""
        with self._lock:
            self._counts[bisect_left(LATENCY_BUCKETS, ns / 1e9)] += 1
            self._sum_ns += ns

    def snapshot(self):
        """Return cumulative counts (one per bound plus +Inf) and the sum in seconds."""
        with self._lock:
            counts, sum_ns = list(self._counts), self._sum_ns
        cum, run = [], 0
        for c in counts:
            run += c
            cum.append(run)
        return cum, sum_ns / 1e9

    def series(self, name, target):
        """Return the bucket, sum and count lines for one target."""
        cum, total_s = self.snapshot()
        lines = ['%s_bucket{target="%s",le="%s"} %d' % (name, target, format(b, "g"), cum[i])
                 for i, b in enumerate(LATENCY_BUCKETS)]
        total = cum[-1]
        lines.append('%s_bucket{target="%s",le="+Inf"} %d' % (name, target, total))
        lines.append('%s_sum{target="%s"} %.6f' % (name, target, total_s))
        lines.append('%s_count{target="%s"} %d' % (name, target, total))
        return "".join(line + "\n" for line in lines)
