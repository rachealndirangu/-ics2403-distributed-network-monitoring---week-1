"""
Retry policies for RPC clients (Milestone 11 extension).

The call semantics of the RPC framework decide WHAT a retry means (re-execute or answer from the reply cache). This module decides
WHEN to retry, which matters just as much: a retry is extra load placed on a server that may already be struggling.

  none                  one attempt                                           (reference)
  immediate             retry at once, up to `attempts`                       (the naive loop most code starts with)
  backoff+jitter        wait a random time in [0, min(cap, base*2^n)] before retry n   ("full jitter": spreads clients out in time)
  backoff+jitter+budget as above, and a retry BUDGET: retries may use at most ~10 % of the call volume, so a failing server is
                        never offered more than ~1.1x its normal load  (token bucket: +0.1 token per call, 1 token per retry)
"""
import random
import threading


class Policy:
    def __init__(self, name, attempts=5, base=0.05, cap=2.0, budget=False, seed=None):
        self.name, self.attempts, self.base, self.cap, self.budget = name, attempts, base, cap, budget
        self.rng = random.Random(seed)
        self.tokens = 10.0
        self.lock = threading.Lock()

    def on_call(self):
        if self.budget:
            with self.lock:
                self.tokens = min(10.0, self.tokens + 0.1)

    def delay(self, retry_number):
        """Seconds to wait before retry number n (1-based); None = do not retry."""
        if self.name == "none" or retry_number >= self.attempts:
            return None
        if self.budget:
            with self.lock:
                if self.tokens < 1.0:
                    return None
                self.tokens -= 1.0
        if self.name == "immediate":
            return 0.0
        return self.rng.uniform(0, min(self.cap, self.base * (2 ** retry_number)))


def make(name, seed=None):
    return {"none": Policy("none", seed=seed), "immediate": Policy("immediate", seed=seed), "backoff+jitter": Policy("backoff+jitter", seed=seed),
            "backoff+jitter+budget": Policy("backoff+jitter+budget", budget=True, seed=seed)}[name]
