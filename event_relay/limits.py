"""Circuit breaker and token bucket for one target.

Neither class locks. The relay holds its lock when it calls them.
Times are float seconds from a steady clock.
"""
CLOSED = "closed"
OPEN = "open"
HALF_OPEN = "half-open"


class Breaker:
    """Closed: calls go out. After `threshold` failures in a row it opens.
    Open: no calls go out until the cooldown ends.
    Half-open: one probe call goes out. Success closes it, failure opens it again.
    """

    def __init__(self, threshold, cooldown):
        self.threshold = threshold
        self.cooldown = cooldown  # seconds
        self.state = CLOSED
        self.fails = 0            # failures in a row while closed
        self.opened_at = 0.0
        self.probing = False      # a half-open probe is in flight
        self.opens = 0            # how often the breaker opened

    def allow(self, now):
        """Report whether a call may go out now. Half-open grants one probe."""
        if self.state == OPEN:
            if now - self.opened_at < self.cooldown:
                return False
            self.state, self.probing = HALF_OPEN, True
            return True
        if self.state == HALF_OPEN:
            if self.probing:
                return False
            self.probing = True
            return True
        return True

    def success(self):
        """Record a call that reached a healthy target."""
        if self.state == OPEN:
            return  # a late result from before the breaker opened
        self.state, self.fails, self.probing = CLOSED, 0, False

    def failure(self, now):
        """Record a failed call. Return True when the breaker just opened."""
        if self.state == HALF_OPEN:
            self._trip(now)
            return True
        if self.state == CLOSED:
            self.fails += 1
            if self.fails >= self.threshold:
                self._trip(now)
                return True
        return False

    def _trip(self, now):
        self.state, self.opened_at, self.fails, self.probing = OPEN, now, 0, False
        self.opens += 1

    def cancel(self):
        """Give back a probe whose call did not finish (for example at shutdown)."""
        if self.state == HALF_OPEN:
            self.probing = False


class Bucket:
    """Token bucket. It refills at `rate` tokens per second up to `burst`."""

    def __init__(self, rate, burst, now):
        self.rate = rate
        self.burst = float(burst)
        self.tokens = float(burst)
        self.last = now

    def ready(self, now):
        """Refill the bucket and report whether one token is available."""
        d = now - self.last
        if d > 0:
            self.tokens = min(self.burst, self.tokens + d * self.rate)
            self.last = now
        return self.tokens >= 1

    def take(self):
        """Spend one token. Call it only after ready returned True."""
        self.tokens -= 1
