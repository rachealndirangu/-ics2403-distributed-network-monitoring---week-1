"""
Milestone 12 extension: a chaos "game day" on the complete pipeline with all 120,000 rows.

    edge gateway -> bus (edge.telemetry) -> 3 core replicas (Bully leader) -> bus (core.processed) -> archiver -> DFS (4 datanodes, R=3) + object store

While the data is flowing we break things on a schedule, with SIGKILL (a crash, no goodbye):

    t = 1.0 s  kill datanode dn1                     (the file system must heal and keep accepting writes)
    t = 2.5 s  kill the current Bully LEADER core    (a new leader must be elected and resume from the committed offset)
    t = 4.0 s  kill the archiver, restart it at 5.0  (it must resume from its last committed offset)
    t = 7.0 s  kill datanode dn2                     (a second storage failure, before the first is necessarily healed)
    t = 9.0 s  restart the dead core                 (it must rejoin)

Success = after the dust settles both stores hold exactly the 120,000 distinct record_ids, nothing under-replicated, nothing lost.
A control run with no chaos gives the reference completion time. A sampler records the state every 0.25 s for the timeline chart.

Run:  python -m system.experiments.m12_chaos [reps]
"""
import os
import statistics
import sys
import threading
import time

import requests

from system.common.bus import LocalBus
from system.edge.replayer import run_replay
from system.experiments.common import dataset, save_csv, save_json
from system.experiments.m12_storage import start_dfs
from system.scripts.cluster import Cluster
from system.scripts.stack import current_leader, edge_core_cloud, wait_for

BASE = 29000
EVENTS = [(1.0, "kill datanode dn1"), (2.5, "kill Bully leader core"), (4.0, "kill archiver"), (5.0, "restart archiver"),
          (7.0, "kill datanode dn2"), (9.0, "restart dead core")]


def run_once(label, chaos, rep, n_rows=None):
    data = dataset()
    n = len(data)
    timeline, events = [], []
    with Cluster() as c:
        start_dfs(c, 4, 3, dead_after=3.0, base=BASE)
        names = edge_core_cloud(c, base=BASE + 200, transport="kafka", core_env={"HEARTBEAT_INTERVAL": 0.5, "ARCHIVE_TOPIC": "core.processed"})
        c.start("archiver", "system.cloud.archiver", BASE + 290, env={"STORAGE": "both", "NAMENODE_URL": c.url("nn"), "ARCHIVE_TOPIC": "core.processed"})
        t0 = time.perf_counter()
        stop = threading.Event()
        killed_core = {}
        bus = LocalBus(c.base_env["LOCAL_BUS_DIR"])

        def mark(name):
            events.append({"run": label, "rep": rep, "t_s": round(time.perf_counter() - t0, 2), "event": name})
            print(f"    t={events[-1]['t_s']:5.2f}s  {name}")

        def sampler():
            while not stop.is_set():
                row = {"run": label, "rep": rep, "t_s": round(time.perf_counter() - t0, 2)}
                try:
                    row["core_rows_persisted"] = sum(c.get(x, "/readings/count", timeout=0.4)["rows_in_db"] for x in names["cores"] if c.alive(x))
                except Exception:
                    row["core_rows_persisted"] = None
                try:
                    row["archiver_rows"] = requests.get(c.url("archiver") + "/stats", timeout=0.4).json()["rows"] if c.alive("archiver") else None
                except Exception:
                    row["archiver_rows"] = None
                try:
                    st = requests.get(c.url("nn") + "/status", timeout=0.4).json()
                    row["datanodes_alive"] = sum(1 for d in st["datanodes"].values() if d["alive"])
                    row["under_replicated_chunks"] = st["under_replicated"]
                except Exception:
                    row["datanodes_alive"] = row["under_replicated_chunks"] = None
                row["leader"] = current_leader(c, names)
                try:                                              # committed position of the archiver in the core.processed log (bytes): monotonic across restarts
                    pos = bus._read_offsets("core.processed", "archiver", bus.partitions("core.processed"))
                    row["archiver_committed_bytes"] = sum(pos.values())
                    row["topic_bytes"] = sum(os.path.getsize(bus._plog("core.processed", p)) for p in range(bus.partitions("core.processed")) if os.path.exists(bus._plog("core.processed", p)))
                except Exception:
                    row["archiver_committed_bytes"] = row["topic_bytes"] = None
                timeline.append(row)
                time.sleep(0.25)

        def chaos_thread():
            sched = [(t, e) for t, e in EVENTS]
            for t, ev in sched:
                while time.perf_counter() - t0 < t:
                    time.sleep(0.02)
                if ev == "kill datanode dn1":
                    c.kill("dn1")
                elif ev == "kill Bully leader core":
                    ld = current_leader(c, names)
                    killed_core["name"] = ld
                    if ld:
                        c.kill(ld)
                        ev = f"kill Bully leader core ({ld})"
                elif ev == "kill archiver":
                    c.kill("archiver")
                elif ev == "restart archiver":
                    c.restart("archiver", wait=False)
                elif ev == "kill datanode dn2":
                    c.kill("dn2")
                elif ev == "restart dead core":
                    if killed_core.get("name"):
                        c.restart(killed_core["name"], wait=False)
                        ev = f"restart dead core ({killed_core['name']})"
                mark(ev)

        threading.Thread(target=sampler, daemon=True).start()
        if chaos:
            threading.Thread(target=chaos_thread, daemon=True).start()
        sent = run_replay(c.url("gateway"), rows=data, chunk=2000, quiet=True)
        sender_s = time.perf_counter() - t0
        mark("all 120,000 rows sent")
        deadline = time.time() + 300
        v = None
        while time.time() < deadline:
            try:
                v = requests.get(c.url("archiver") + "/verify", timeout=90).json()
                if v["object"]["distinct_record_ids"] >= n and v["dfs"]["distinct_record_ids"] >= n:
                    break
            except Exception:
                pass
            time.sleep(2.0)
        done = time.perf_counter() - t0
        mark("verification finished")
        stop.set()
        time.sleep(0.5)
        total = max((r.get("topic_bytes") or 0) for r in timeline) or 1
        for r in timeline:                                         # share of the final core.processed log that the archiver had committed
            r["archived_pct_of_log"] = round(100.0 * (r.get("archiver_committed_bytes") or 0) / total, 1) if r.get("archiver_committed_bytes") is not None else None
        try:
            v = requests.get(c.url("archiver") + "/verify", timeout=120).json()
            nn = requests.get(c.url("nn") + "/status", timeout=5).json()
            ast = requests.get(c.url("archiver") + "/stats", timeout=5).json()
        except Exception as e:
            print("    verify failed:", e)
            return None, timeline, events
        # let the namenode finish healing before reading the final replication state
        for _ in range(60):
            nn = requests.get(c.url("nn") + "/status", timeout=5).json()
            if nn["under_replicated"] == 0:
                break
            time.sleep(1.0)
        row = {"run": label, "rep": rep, "rows_in": n, "distinct_in_object_store": v["object"]["distinct_record_ids"], "distinct_in_dfs": v["dfs"]["distinct_record_ids"],
               "rows_lost": n - min(v["object"]["distinct_record_ids"], v["dfs"]["distinct_record_ids"]),
               "objects_object_store": v["object"]["objects"], "objects_dfs": v["dfs"]["objects"], "sender_s": round(sender_s, 1), "complete_s": round(done, 1),
               "failures_injected": len(EVENTS) - 2 if chaos else 0, "dfs_datanodes_alive_end": sum(1 for d in nn["datanodes"].values() if d["alive"]),
               "dfs_under_replicated_end": nn["under_replicated"], "dfs_re_replications": nn["re_replications"], "archiver_write_errors_last_life": ast["write_errors"], "dfs_write_retries_last_life": ast.get("dfs_write_retries"),
               "archiver_last_error": ast["last_error"]}
        print(f"  {label} rep{rep}: object store {row['distinct_in_object_store']}/{n}  DFS {row['distinct_in_dfs']}/{n}  lost {row['rows_lost']}  "
              f"done in {row['complete_s']} s  under-replicated at end {row['dfs_under_replicated_end']}")
        return row, timeline, events


def main(reps=3):
    rows, tl, ev = [], [], []
    for label, chaos in (("control (no failures)", False), ("chaos game day", True)):
        for rep in range(1, reps + 1):
            print(f"{label} rep{rep}")
            r, t, e = run_once(label, chaos, rep)
            if r:
                rows.append(r)
            if rep == 1:
                tl.extend(t)
                ev.extend(e)
    save_csv("m12_chaos_runs.csv", rows)
    save_csv("m12_chaos_timeline.csv", tl)
    save_csv("m12_chaos_events.csv", ev)
    summ = {}
    for label in ("control (no failures)", "chaos game day"):
        a = [r for r in rows if r["run"] == label]
        if a:
            summ[label] = {"runs": len(a), "rows_lost_total": sum(r["rows_lost"] for r in a), "complete_s_mean": round(statistics.mean(r["complete_s"] for r in a), 1),
                           "under_replicated_end_max": max(r["dfs_under_replicated_end"] for r in a)}
    save_json("m12_chaos_summary.json", {"runs": rows, "summary": summ, "events": EVENTS})
    return rows


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 3)
