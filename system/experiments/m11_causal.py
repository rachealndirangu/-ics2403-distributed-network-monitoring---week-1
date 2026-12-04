"""
Milestone 11 extension: causal consistency in the distributed shared memory -- "the reply that arrives before the question".

Three nodes share memory. The classic causality anomaly (a comment thread):

    node 0 writes   x = 1     ("the question")
    node 1 READS x = 1, then writes   y = 1    ("the reply")      -> the reply causally depends on the question
    node 2 sees y = 1 and then reads x          -> it must see x = 1;  seeing x = 0 means the reply showed up before the question

The link from node 0 to node 2 is slow (40 ms) while node 1 to node 2 is fast: exactly the skew that real networks produce.

  strong    write-invalidate (sequentially consistent)      -- never shows the anomaly, pays an invalidation round on writes
  eventual  write-update, last writer wins                  -- cheap, but updates can overtake each other
  causal    write-update + vector clocks, held back until dependencies arrive  -- the middle road (this experiment)

Hypotheses
  H1 eventual shows the anomaly in nearly every trial when the link is skewed, and (almost) never when all links are equally fast.
  H2 strong and causal never show it; causal does it with local reads and one-way updates (no invalidation round).
  H3 causal pays for safety with visibility delay: the reply becomes visible at node 2 only after the question has arrived (about the slow-link delay).

Run:  python -m system.experiments.m11_causal [trials]
"""
import statistics
import sys
import time

import requests

from system.common.metrics import summarize
from system.experiments.common import save_csv, save_json
from system.scripts.cluster import Cluster

BASE = 27300
SLOW_MS = 40


def start(c, mode, base, n=3):
    peers = ",".join(f"{i}=http://127.0.0.1:{base + i}" for i in range(n))
    for i in range(n):
        c.start(f"d{i}", "system.dsm.node", base + i, env={"NODE_INDEX": i, "PEERS": peers, "MODE": mode})
    return [c.url(f"d{i}") for i in range(n)]


def op(url, kind, **body):
    t = time.perf_counter()
    r = requests.post(url + "/" + kind, json=body, timeout=5).json()
    return r, (time.perf_counter() - t) * 1000


def wait_value(url, key, want, timeout=3.0):
    end = time.perf_counter() + timeout
    while time.perf_counter() < end:
        r, ms = op(url, "read", key=key)
        if r.get("value") == want:
            return time.perf_counter()
        time.sleep(0.001)
    return None


def trial_set(mode, skew, trials, base):
    with Cluster() as c:
        urls = start(c, mode, base)
        if skew:
            requests.post(urls[2] + "/slow", json={"origin": 0, "ms": SLOW_MS})
        anomalies, w_lat, r_lat, vis, stuck = 0, [], [], [], 0
        for i in range(trials):
            x, y = f"q{i}", f"a{i}"
            _, ms = op(urls[0], "write", key=x, value=1)
            w_lat.append(ms)
            if wait_value(urls[1], x, 1) is None:
                stuck += 1
                continue
            _, ms = op(urls[1], "write", key=y, value=1)
            w_lat.append(ms)
            tb = time.perf_counter()
            seen = wait_value(urls[2], y, 1)
            if seen is None:
                stuck += 1
                continue
            vis.append((seen - tb) * 1000)
            r, ms = op(urls[2], "read", key=x)
            r_lat.append(ms)
            anomalies += int(r.get("value") != 1)
        stats = [requests.get(u + "/stats").json() for u in urls]
        msgs = sum(s["net_msgs"] or 0 for s in stats)
        held = sum(s["ops"].get("causal_held_back", 0) for s in stats)
    done = trials - stuck
    return {"mode": mode, "link": f"node0->node2 slowed by {SLOW_MS} ms" if skew else "all links equally fast", "trials": done, "anomalies": anomalies,
            "anomaly_pct": round(100 * anomalies / max(done, 1), 1), "write_ms_mean": round(statistics.mean(w_lat), 2), "read_ms_mean": round(statistics.mean(r_lat), 2),
            "reply_visible_at_node2_ms_median": round(statistics.median(vis), 1), "reply_visible_at_node2_ms_p95": round(summarize(vis)["p95"], 1),
            "messages_per_trial": round(msgs / max(trials, 1), 1), "updates_held_back": held, "trials_timed_out": stuck}


def main(trials=150):
    rows = []
    base = BASE
    for skew in (True, False):
        for mode in ("eventual", "causal", "strong"):
            r = trial_set(mode, skew, trials, base)
            base += 10
            rows.append(r)
            print(f"  {mode:8} {r['link']:34}: anomalies {r['anomalies']}/{r['trials']} ({r['anomaly_pct']}%), write {r['write_ms_mean']} ms, read {r['read_ms_mean']} ms, "
                  f"reply visible at node 2 after {r['reply_visible_at_node2_ms_median']} ms, {r['messages_per_trial']} msgs/trial, held back {r['updates_held_back']}")
    save_csv("m11_causal.csv", rows)
    save_json("m11_causal.json", {"trials": trials, "slow_ms": SLOW_MS, "rows": rows})
    return rows


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 150)
