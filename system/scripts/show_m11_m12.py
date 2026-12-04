"""
Print the saved Milestone 11 and 12 results as plain tables, with no cluster and no waiting (a safe fallback if a live demo fails).

    python -m system.scripts.show_m11_m12
"""
import csv
import os

R = os.path.join(os.path.dirname(__file__), "..", "..", "results")


def rows(name):
    with open(os.path.join(R, name), newline="") as f:
        return list(csv.DictReader(f))


def table(title, header, body):
    print(f"\n== {title} ==")
    widths = [max(len(str(x)) for x in col) for col in zip(header, *body)]
    for line in [header] + body:
        print("  " + "  ".join(str(x).ljust(w) for x, w in zip(line, widths)))


def f1(x, d=1):
    return f"{float(x):.{d}f}"


def main():
    sem = rows("m11_call_semantics.csv")
    table("M11  RPC call semantics (200 calls, some replies lost)", ["semantics", "returned ok", "server executions", "duplicates", "outcome"],
          [[r["semantics"], r["calls_returned_ok"], r["server_executions"], r["duplicate_executions"], r["outcome"]] for r in sem])

    b = {(r["payload"], r["implementation"]): r for r in rows("m11_rpc_benchmark.csv")}
    out = []
    for p in ("small: get_site", "medium: put 100 readings", "large: put 5000 readings"):
        rest, grpc = float(b[(p, "REST/JSON")]["mean_ms"]), float(b[(p, "gRPC/protobuf")]["mean_ms"])
        out.append([p, f"{rest:.2f} ms", f"{grpc:.2f} ms", f"{rest / grpc:.1f}x"])
    table("M11  REST vs gRPC (mean latency)", ["payload", "REST", "gRPC", "gRPC faster by"], out)

    sync = rows("m11_dsm_synchronization.csv")
    table("M11  shared counter, 160 increments", ["update style", "final counter", "lost updates", "seconds"],
          [[r["update style"], r["final_counter"], r["lost_updates"], r["wall_s"]] for r in sync])

    st = rows("m11_retry_storm_summary.csv")
    table("M11  retry storm (3 runs per policy; 4 s slowdown, then full capacity)",
          ["policy", "recovered", "calls/s in last 10 s (baseline 126)", "attempts per call", "calls failed %", "server work wasted %"],
          [[r["policy"], r["recovered_runs"], r["goodput_last_10s_per_s"], r["attempts_per_call"], r["calls_failed_pct"], r["wasted_server_work_pct"]] for r in st])

    ca = rows("m11_causal.csv")
    table("M11  causal consistency (reply seen before its question)", ["mode", "link", "trials", "anomalies", "anomaly %", "reply visible at node 2 (ms)"],
          [[r["mode"], r["link"], r["trials"], r["anomalies"], r["anomaly_pct"], r["reply_visible_at_node2_ms_median"]] for r in ca])

    ec = rows("m12_erasure_summary.csv")
    table("M12  erasure coding vs 3 copies (12 MB file, 6 datanodes)",
          ["scheme", "disk per byte", "write MB/s", "read MB/s", "repair traffic x", "lost % with 3 nodes down"],
          [[r["scheme"], r["storage_overhead_x"], r["write_mb_s"], r["read_healthy_mb_s"], r["repair_traffic_x_lost_data"], r["lost_pct_3_dead_avg"]] for r in ec])

    ch = rows("m12_chaos_runs.csv")
    table("M12  chaos game day (120,000 rows)", ["run", "rep", "rows lost", "complete (s)", "re-replications", "write failovers"],
          [[r["run"], r["rep"], r["rows_lost"], r["complete_s"], r["dfs_re_replications"], r["dfs_write_retries_last_life"] or 0] for r in ch])
    bf = rows("m12_chaos_before_fix_runs.csv")
    for r in bf:
        if r["run"].startswith("chaos"):
            print(f"\n  Before the fixes the same schedule lost {int(r['rows_lost']):,} of 120,000 rows "
                  f"({int(r['distinct_in_dfs']):,} arrived). Raw results: results/m12_chaos_before_fix_*.csv")


if __name__ == "__main__":
    main()
