"""
Milestone 11 extension: retry storms -- why call semantics are not enough, and what backoff buys.

A server has capacity for about 200 requests/s. Independent users arrive at about 120/s (60 % load, Poisson arrivals: open loop, like real traffic,
so a slow server does not slow its callers down). For 4 s the server loses half its capacity
(a slow disk, a GC pause, a noisy neighbour), then recovers completely. Every client times out after 250 ms and retries per its policy.
Abandoned requests are still executed by the server, so every timeout adds work and removes nothing.

  none                    one attempt
  immediate               up to 5 attempts, no pause between them
  backoff+jitter          up to 5 attempts, random exponential waits ("full jitter")
  backoff+jitter+budget   as above, plus a retry budget of ~10 % of the call volume

Hypotheses
  H1 with immediate retries the offered load rises above capacity during the slowdown and the system does NOT recover when capacity returns
     (metastable failure): the backlog of abandoned requests keeps latency above the timeout.
  H2 backoff with jitter recovers because retries are spread out and the backlog drains; a retry budget recovers fastest and wastes least work.
  H3 the reference "none" recovers at once but fails more calls during the slowdown itself: retries have a real benefit, only unbounded ones are dangerous.

Run:  python -m system.experiments.m11_retry_storm [reps]
"""
import random
import statistics
import sys
import threading
import time

import requests

from system.experiments.common import save_csv, save_json
from system.rpc.retry import make
from system.scripts.cluster import Cluster

BASE = 32000
ARRIVALS_PER_S = 120.0
TIMEOUT_S = 0.25
DURATION, DEGRADE_AT, DEGRADE_END = 32.0, 6.0, 10.0
POLICIES = ["none", "immediate", "backoff+jitter", "backoff+jitter+budget"]


def one_call(url, policy, t0, log):
    """One logical call: attempts and pauses per the retry policy. Records every attempt and the final outcome."""
    s = requests.Session()
    call_start = time.perf_counter()
    policy.on_call()
    attempt, ok = 0, False
    while True:
        a0 = time.perf_counter()
        try:
            r = s.post(url + "/work", json={}, timeout=TIMEOUT_S)
            ok = r.status_code == 200
        except requests.RequestException:
            ok = False
        log.append(("attempt", a0 - t0))
        if ok:
            break
        attempt += 1
        d = policy.delay(attempt)
        if d is None:
            break
        if d:
            time.sleep(d)
    log.append(("ok" if ok else "fail", time.perf_counter() - t0, time.perf_counter() - call_start))
    s.close()


def run(policy_name, rep):
    with Cluster() as c:
        c.start("srv", "system.rpc.capacity_server", BASE + rep, env={"CAPACITY": 2, "SERVICE_MS": 10})
        url = c.url("srv")
        policy = make(policy_name, seed=rep)
        log = []
        rng = random.Random(rep)
        t0 = time.perf_counter()
        stop_at = t0 + DURATION
        ths = []

        def arrivals():
            nxt = t0
            while nxt < stop_at:
                d = nxt - time.perf_counter()
                if d > 0:
                    time.sleep(d)
                t = threading.Thread(target=one_call, args=(url, policy, t0, log), daemon=True)
                t.start()
                ths.append(t)
                nxt += rng.expovariate(ARRIVALS_PER_S)
        gen = threading.Thread(target=arrivals, daemon=True)
        gen.start()
        waits = []

        def poll():
            while time.perf_counter() < stop_at:
                try:
                    waits.append((time.perf_counter() - t0, requests.get(url + "/stats", timeout=0.5).json()["waiting"]))
                except Exception:
                    pass
                time.sleep(0.25)
        threading.Thread(target=poll, daemon=True).start()
        time.sleep(max(0, DEGRADE_AT - (time.perf_counter() - t0)))
        requests.post(url + "/admin", json={"capacity": 1})
        time.sleep(max(0, DEGRADE_END - (time.perf_counter() - t0)))
        requests.post(url + "/admin", json={"capacity": 2})
        gen.join(DURATION + 5)
        for t in list(ths):
            t.join(10)
        st = requests.get(url + "/stats", timeout=5).json()
    events = list(log)
    n = int(DURATION)
    good, att, fail = [0] * n, [0] * n, [0] * n
    lat_after = []
    for e in events:
        b = int(e[1])
        if b >= n:
            continue
        if e[0] == "attempt":
            att[b] += 1
        elif e[0] == "ok":
            good[b] += 1
            if e[1] >= DEGRADE_END:
                lat_after.append(e[2])
        else:
            fail[b] += 1
    base = statistics.median(good[1:int(DEGRADE_AT)])
    rec = None
    for b in range(int(DEGRADE_END), n - 2):
        if all(good[x] >= 0.9 * base for x in (b, b + 1, b + 2)):
            rec = b - DEGRADE_END
            break
    calls = sum(good) + sum(fail)
    succ = sum(good)
    row = {"policy": policy_name, "rep": rep, "baseline_goodput_per_s": base, "goodput_during_slowdown_per_s": round(statistics.mean(good[int(DEGRADE_AT):int(DEGRADE_END)]), 1),
           "goodput_last_10s_per_s": round(statistics.mean(good[n - 10:]), 1), "seconds_to_recover": rec, "recovered": rec is not None,
           "attempts_per_call": round(sum(att) / max(calls, 1), 2), "calls_failed_pct": round(100 * sum(fail) / max(calls, 1), 1),
           "wasted_server_work_pct": round(100 * max(0, st["served"] - succ) / max(st["served"], 1), 1), "max_queue": st["max_waiting"],
           "peak_attempts_per_s": max(att), "p95_latency_after_slowdown_ms": round(1000 * sorted(lat_after)[int(0.95 * len(lat_after))], 0) if lat_after else None}
    series = [{"policy": policy_name, "rep": rep, "t_s": b, "goodput_per_s": good[b], "attempts_per_s": att[b], "failed_calls_per_s": fail[b]} for b in range(n)]
    return row, series


def main(reps=3):
    rows, series = [], []
    for pol in POLICIES:
        for rep in range(1, reps + 1):
            r, s = run(pol, rep)
            rows.append(r)
            if rep == 1:
                series.extend(s)
            print(f"  {pol:22} rep{rep}: base {r['baseline_goodput_per_s']}/s, during {r['goodput_during_slowdown_per_s']}/s, last-10s {r['goodput_last_10s_per_s']}/s, "
                  f"recover {r['seconds_to_recover']} s, attempts/call {r['attempts_per_call']}, failed {r['calls_failed_pct']}%, wasted {r['wasted_server_work_pct']}%, queue {r['max_queue']}")
    save_csv("m11_retry_storm_runs.csv", rows)
    save_csv("m11_retry_storm_timeline.csv", series)
    summ = []
    for pol in POLICIES:
        a = [r for r in rows if r["policy"] == pol]
        rec = [r["seconds_to_recover"] for r in a if r["recovered"]]
        summ.append({"policy": pol, "recovered_runs": f"{len(rec)}/{len(a)}", "seconds_to_recover_mean": round(statistics.mean(rec), 1) if rec else None,
                     "goodput_last_10s_per_s": round(statistics.mean(r["goodput_last_10s_per_s"] for r in a), 1),
                     "baseline_goodput_per_s": round(statistics.mean(r["baseline_goodput_per_s"] for r in a), 1),
                     "attempts_per_call": round(statistics.mean(r["attempts_per_call"] for r in a), 2), "calls_failed_pct": round(statistics.mean(r["calls_failed_pct"] for r in a), 1),
                     "wasted_server_work_pct": round(statistics.mean(r["wasted_server_work_pct"] for r in a), 1), "max_queue": round(statistics.mean(r["max_queue"] for r in a), 0),
                     "peak_attempts_per_s": round(statistics.mean(r["peak_attempts_per_s"] for r in a), 0)})
    save_csv("m11_retry_storm_summary.csv", summ)
    save_json("m11_retry_storm_summary.json", {"arrivals_per_s": ARRIVALS_PER_S, "timeout_s": TIMEOUT_S, "duration_s": DURATION, "slowdown": [DEGRADE_AT, DEGRADE_END], "summary": summ, "runs": rows})
    return summ


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 3)
