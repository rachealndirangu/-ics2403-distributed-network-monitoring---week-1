"""
Live demos for Milestones 11 and 12 (each one runs on this machine in under a minute or two, nothing to install beyond requirements-system.txt).

    python -m system.scripts.demo_m11_m12 causal      the reply that arrives before the question (10 s)
    python -m system.scripts.demo_m11_m12 erasure     same safety as 3 copies with 44 % less disk; kill 2, then 3 datanodes (40 s)
    python -m system.scripts.demo_m11_m12 chaos       break the file system, a core, the leader and the archiver while 120,000 rows flow (40 s)
    python -m system.scripts.demo_m11_m12 retry       a 4 s slowdown: naive retries vs a retry budget (about 70 s)
    python -m system.scripts.demo_m11_m12 all
"""
import os
import sys
import time

import requests


def causal():
    from system.experiments.m11_causal import trial_set
    print("\n== CAUSAL CONSISTENCY ==  node 0 writes a question, node 1 reads it and writes the reply, node 2 reads the reply and then the question.")
    print("   The link from node 0 to node 2 is slow (40 ms). Does node 2 ever see the reply WITHOUT the question?\n")
    for i, mode in enumerate(("eventual", "causal")):
        r = trial_set(mode, True, 40, 26500 + 10 * i)
        print(f"   {mode:9} {r['anomalies']:>2} of {r['trials']} reads saw the reply before the question ({r['anomaly_pct']} %)   reply visible after {r['reply_visible_at_node2_ms_median']} ms")
    print("\n   Causal consistency held the reply back until the question arrived: never wrong, a little later.")


def erasure():
    import hashlib
    from system.experiments.m12_erasure import NODES, disk_bytes, make_client, timed_read
    from system.experiments.m12_storage import start_dfs
    from system.scripts.cluster import Cluster
    print("\n== ERASURE CODING vs 3 COPIES ==  6 datanodes, one 6 MB file stored both ways.\n")
    data = os.urandom(6 << 20)
    for scheme, label in (("replication", "3 full copies"), ("erasure", "erasure code RS(3,2): 3 data + 2 parity shards")):
        with Cluster() as c:
            start_dfs(c, 6, 3, dead_after=3.0, base=26700 + (0 if scheme == "replication" else 100))
            cl = make_client(scheme, c)
            cl.put("/demo.bin", data)
            print(f"   {label}")
            print(f"     disk used: {disk_bytes(c) / len(data):.2f} bytes per byte stored")
            for n, victim in enumerate(["dn1", "dn2", "dn3"], 1):
                c.kill(victim)
                t, ok = timed_read(cl, "/demo.bin", data)
                print(f"     {n} datanode(s) dead: file {'READS CORRECTLY' if ok else 'IS DAMAGED (cannot read all of it)'}")
            print()
    print("   Both survive any 2 failures. Erasure coding needs far less disk; a third failure is where both start to lose data.")


def chaos():
    from system.experiments.m12_chaos import run_once
    print("\n== CHAOS GAME DAY ==  120,000 rows flow edge -> bus -> 3 cores -> bus -> archiver -> file system + object store.")
    print("   While they flow we kill: a datanode, the elected leader, the archiver, a second datanode.\n")
    row, _, _ = run_once("chaos game day", True, 1)
    if row:
        print(f"\n   Result: {row['distinct_in_object_store']:,} of 120,000 rows in the object store, {row['distinct_in_dfs']:,} in the file system, "
              f"{row['rows_lost']} lost, {row['dfs_under_replicated_end']} chunks under-replicated, finished in {row['complete_s']} s.")


def retry():
    from system.experiments.m11_retry_storm import DEGRADE_END, DEGRADE_AT, run
    print("\n== RETRY STORM ==  a server that can do ~200 requests/s gets 120/s. At t=6 s it loses half its capacity for 4 s.\n")
    for pol in ("immediate", "backoff+jitter+budget"):
        r, series = run(pol, 1)
        line = " ".join(f"{s['goodput_per_s']:>3}" for s in series[::2])
        print(f"   {pol:22} successful calls/s every 2 s: {line}")
        print(f"   {'':22} recovered: {'in ' + str(r['seconds_to_recover']) + ' s' if r['recovered'] else 'NO (still failing at the end)'}   attempts per call {r['attempts_per_call']}   abandoned requests piled up at the server: {r['max_queue']}")
    print(f"\n   (slowdown was between t={DEGRADE_AT:.0f} s and t={DEGRADE_END:.0f} s)")


if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    demos = {"causal": causal, "erasure": erasure, "chaos": chaos, "retry": retry}
    for name in (demos if which == "all" else [which]):
        demos[name]()
