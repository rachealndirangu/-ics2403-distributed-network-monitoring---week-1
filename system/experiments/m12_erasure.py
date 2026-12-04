"""
Milestone 12 extension: erasure coding against 3-way replication in the distributed file system.

Question: can we keep the "survive two lost datanodes" guarantee of 3 replicas while storing far less?

  scheme A  replication R=3            3.00x raw storage, tolerates any 2 lost datanodes
  scheme B  Reed-Solomon RS(3,2)       1.67x raw storage, tolerates any 2 lost datanodes   (3 data + 2 parity shards)

Measured on a real 6-datanode file system (separate processes, real disks, real HTTP), 12 MB file, 3 repetitions each:
  1 storage      bytes actually on the datanodes' disks per logical byte
  2 speed        write and read throughput, healthy and DEGRADED (1 and 2 datanodes just killed, nothing repaired yet)
  3 tolerance    what is still readable after 1, 2 and 3 datanodes die (real reads) + the share of data lost over every kill-set
  4 repair       traffic and time to rebuild what one dead datanode held

Hypotheses
  H1 RS(3,2) stores about 1.67 bytes per byte, replication 3.0 -- both survive any 2 failures.
  H2 erasure-coded writes move fewer bytes than the replication pipeline but cost CPU (encode); degraded reads cost CPU (decode).
  H3 repair is where erasure coding pays: rebuilding one shard reads k=3 shards, so it moves about 4x the lost data, against 1x for replication.
  H4 with 3 simultaneous failures both schemes lose data; the share lost is measured, not assumed.

Run:  python -m system.experiments.m12_erasure
"""
import hashlib
import itertools
import os
import statistics
import time

import requests

from system.experiments.common import save_csv, save_json
from system.experiments.m12_storage import heal_time, start_dfs
from system.scripts.cluster import Cluster
from system.storage.dfs_client import DfsClient
from system.storage.ec_client import EcDfsClient

BASE = 28000
SIZE_MB = 12
K, M, SHARD = 3, 2, 256 << 10
STRIPE = K * SHARD
NODES = [f"dn{i}" for i in range(1, 7)]      # 6 datanodes: a stripe of 5 shards then still has a spare node to rebuild onto


def disk_bytes(c):
    """Bytes of chunk data on every datanode's disk (checksum sidecars excluded)."""
    tot = 0
    for n in NODES:
        d = os.path.join(c.workdir, n)
        for f in os.listdir(d):
            if not f.endswith((".sum", ".tmp")):
                tot += os.path.getsize(os.path.join(d, f))
    return tot


def layout(c, path):
    return requests.get(c.url("nn") + "/locate", params={"path": path}).json()["chunks"]


def lost_share(chunks, scheme, killed):
    """Share of the file's bytes that can no longer be read when the datanodes in `killed` are gone (from the real placement)."""
    if scheme == "replication":
        lost = sum(c["size"] for c in chunks if all(r["name"] in killed for r in c["replicas"]))
        return lost / sum(c["size"] for c in chunks)
    lost = n = 0
    for s in range(len(chunks) // (K + M)):
        group = chunks[s * (K + M):(s + 1) * (K + M)]
        alive = sum(1 for c in group if c["replicas"][0]["name"] not in killed)
        n += 1
        lost += int(alive < K)
    return lost / n


def make_client(scheme, c):
    return DfsClient(c.url("nn"), chunk_size=STRIPE) if scheme == "replication" else EcDfsClient(c.url("nn"), K, M, SHARD)


def timed_read(cl, path, data):
    t0 = time.perf_counter()
    try:
        ok = cl.get(path) == data
    except IOError:
        ok = False
    return time.perf_counter() - t0, ok


def one_rep(scheme, rep, data):
    row = {"scheme": scheme, "rep": rep}
    path = "/bench/file.bin"
    with Cluster() as c:
        start_dfs(c, 6, 3, dead_after=3.0, base=BASE)
        cl = make_client(scheme, c)
        t0 = time.perf_counter()
        info = cl.put(path, data)
        w = time.perf_counter() - t0
        row["write_mb_s"] = round(SIZE_MB / w, 1)
        if scheme != "replication":
            row["distinct_nodes_per_stripe"] = info["distinct_nodes_per_stripe"]
            row["encode_ms_total"] = round(cl.stats["encode_s"] * 1000, 1)
        chunks = layout(c, path)
        row["raw_mb_on_disk"] = round(disk_bytes(c) / (1 << 20), 2)
        row["storage_overhead_x"] = round(disk_bytes(c) / len(data), 2)
        r, ok = timed_read(cl, path, data)
        row["read_healthy_mb_s"] = round(SIZE_MB / r, 1)
        row["read_healthy_ok"] = ok
        # share of data lost for every set of 1, 2, 3 dead datanodes (real placement)
        sc = "replication" if scheme == "replication" else "ec"
        for n in (1, 2, 3):
            shares = [lost_share(chunks, sc, set(ks)) for ks in itertools.combinations(NODES, n)]
            row[f"lost_share_{n}_dead_avg_pct"] = round(100 * statistics.mean(shares), 1)
            row[f"lost_share_{n}_dead_worst_pct"] = round(100 * max(shares), 1)
        # real reads while datanodes die, nothing repaired in between
        for n, victim in enumerate(["dn1", "dn2", "dn3"], 1):
            c.kill(victim)
            r, ok = timed_read(cl, path, data)
            row[f"read_{n}_dead_mb_s"] = round(SIZE_MB / r, 1) if ok else None
            row[f"read_{n}_dead_correct"] = ok
        if scheme != "replication":
            row["decode_ms_total"] = round(cl.stats["decode_s"] * 1000, 1)
            row["degraded_stripes_read"] = cl.stats["degraded_stripes"]
    return row


def repair_rep(scheme, rep, data):
    row = {"scheme": scheme, "rep": rep}
    path = "/bench/file.bin"
    with Cluster() as c:
        start_dfs(c, 6, 3, dead_after=3.0, base=BASE + 100)
        cl = make_client(scheme, c)
        cl.put(path, data)
        chunks = layout(c, path)
        held = sum(ch["size"] for ch in chunks if any(r["name"] == "dn1" for r in ch["replicas"]))
        row["bytes_held_by_dead_node_mb"] = round(held / (1 << 20), 2)
        c.kill("dn1")
        if scheme == "replication":
            det, heal, st = heal_time(c, ["dn1"], 60)
            row["seconds_until_detected"] = det
            row["seconds_until_fully_replicated"] = heal
            row["network_mb_moved"] = round(held / (1 << 20), 2)          # each lost copy is copied exactly once
            row["traffic_x_lost_data"] = 1.0
        else:
            t0 = time.time()
            while requests.get(c.url("nn") + "/status").json()["datanodes"]["dn1"]["alive"]:
                time.sleep(0.2)
            det = round(time.time() - t0, 2)
            live = {n: c.url(n) for n in NODES if n != "dn1"}
            rep_stats = cl.repair(path, live)
            row["seconds_until_detected"] = det
            row["seconds_until_fully_replicated"] = round(det + rep_stats["seconds"], 2)
            row["repair_seconds_after_detect"] = rep_stats["seconds"]
            row["shards_rebuilt"] = rep_stats["shards_rebuilt"]
            moved = rep_stats["bytes_read"] + rep_stats["bytes_written"]
            row["network_mb_moved"] = round(moved / (1 << 20), 2)
            row["traffic_x_lost_data"] = round(moved / held, 2)
        r, ok = timed_read(cl, path, data)
        row["final_read_correct"] = ok
        # after repair a second failure must still be survivable (full redundancy restored)
        c.kill("dn2")
        r2, ok2 = timed_read(cl, path, data)
        row["read_after_repair_and_second_failure_correct"] = ok2
    return row


def main(reps=3):
    data = os.urandom(SIZE_MB << 20)
    res_main, res_rep = [], []
    for scheme in ("replication", "erasure"):
        for rep in range(1, reps + 1):
            row = one_rep(scheme, rep, data)
            res_main.append(row)
            print(f"  {scheme:11} rep{rep}: storage {row['storage_overhead_x']}x, write {row['write_mb_s']} MB/s, read {row['read_healthy_mb_s']} MB/s, "
                  f"after 1/2/3 dead correct={row['read_1_dead_correct']}/{row['read_2_dead_correct']}/{row['read_3_dead_correct']}")
            row2 = repair_rep(scheme, rep, data)
            res_rep.append(row2)
            print(f"  {scheme:11} rep{rep}: repair moved {row2['network_mb_moved']} MB for {row2['bytes_held_by_dead_node_mb']} MB lost ({row2['traffic_x_lost_data']}x), "
                  f"healthy after {row2['seconds_until_fully_replicated']} s, final read ok={row2['final_read_correct']}, second failure ok={row2['read_after_repair_and_second_failure_correct']}")
    save_csv("m12_erasure_runs.csv", res_main)
    save_csv("m12_erasure_repair.csv", res_rep)

    def avg(rows, key):
        v = [r[key] for r in rows if r.get(key) is not None]
        return round(statistics.mean(v), 2) if v else None
    summary = []
    for scheme in ("replication", "erasure"):
        a = [r for r in res_main if r["scheme"] == scheme]
        b = [r for r in res_rep if r["scheme"] == scheme]
        summary.append({"scheme": "replication R=3" if scheme == "replication" else f"erasure RS({K},{M})",
                        "storage_overhead_x": avg(a, "storage_overhead_x"), "write_mb_s": avg(a, "write_mb_s"), "read_healthy_mb_s": avg(a, "read_healthy_mb_s"),
                        "read_1_dead_mb_s": avg(a, "read_1_dead_mb_s"), "read_2_dead_mb_s": avg(a, "read_2_dead_mb_s"),
                        "correct_after_1_dead": all(r["read_1_dead_correct"] for r in a), "correct_after_2_dead": all(r["read_2_dead_correct"] for r in a),
                        "correct_after_3_dead_runs": f"{sum(r['read_3_dead_correct'] for r in a)}/{len(a)}",
                        "lost_pct_3_dead_avg": avg(a, "lost_share_3_dead_avg_pct"), "lost_pct_3_dead_worst": avg(a, "lost_share_3_dead_worst_pct"),
                        "repair_traffic_x_lost_data": avg(b, "traffic_x_lost_data"), "repair_network_mb": avg(b, "network_mb_moved"),
                        "seconds_until_healthy": avg(b, "seconds_until_fully_replicated"),
                        "second_failure_survived_after_repair": all(r["read_after_repair_and_second_failure_correct"] for r in b)})
    save_csv("m12_erasure_summary.csv", summary)
    save_json("m12_erasure_summary.json", {"file_mb": SIZE_MB, "reps": reps, "summary": summary, "runs": res_main, "repair": res_rep})
    return summary


if __name__ == "__main__":
    main()
