"""
Erasure-coded file client for the HDFS-style file system (Milestone 12 extension).

Instead of storing every chunk three times, a file is cut into STRIPES of k data shards; m parity shards are added and the
k+m shards go to k+m DIFFERENT datanodes (replication=1 for the shard itself). Any k shards rebuild the stripe.

    put   encode each stripe, one allocate() call for all shards (so the namenode spreads each stripe over distinct nodes)
    get   read the k data shards; if one is unreachable or corrupt read parity shards and DECODE (a "degraded read")
    repair  after a datanode dies: for every stripe that lost a shard read k survivors, recompute the lost shard and write it
            to a live node that holds no other shard of that stripe.   (replication would just copy one chunk: 1x traffic;
            erasure coding reads k shards to rebuild one: ~k x traffic -- the price of the smaller footprint, measured.)

The stripe layout (k, m, shard size, length) is kept in a small sidecar file stored with ordinary 3-way replication.
"""
import hashlib
import json
import math
import time

import requests

from system.storage import erasure
from system.storage.dfs_client import DfsClient


class EcDfsClient:
    def __init__(self, namenode_url, k=3, m=2, shard_size=256 << 10):
        self.nn, self.k, self.m, self.shard_size = namenode_url.rstrip("/"), k, m, shard_size
        self.meta = DfsClient(namenode_url, chunk_size=1 << 20)        # sidecar with default (3-way) replication
        self.s = requests.Session()
        self.stats = {"shards_written": 0, "bytes_written": 0, "shards_read": 0, "bytes_read": 0, "degraded_stripes": 0,
                      "decode_s": 0.0, "encode_s": 0.0, "checksum_errors": 0, "stripes_unreadable": 0}

    # ------------------------------------------------------------------ write
    def put(self, path, data):
        k, m, ss = self.k, self.m, self.shard_size
        stripe_bytes = k * ss
        n_stripes = max(1, math.ceil(len(data) / stripe_bytes))
        t0 = time.perf_counter()
        shards = []
        for s in range(n_stripes):
            shards.extend(erasure.make_shards(data[s * stripe_bytes:(s + 1) * stripe_bytes], k, m, ss))
        self.stats["encode_s"] += time.perf_counter() - t0
        alloc = self.s.post(self.nn + "/allocate", json={"path": path, "n_chunks": len(shards), "replication": 1}, timeout=10)
        alloc.raise_for_status()
        chunks = alloc.json()["chunks"]
        meta, distinct = [], True
        for s in range(n_stripes):
            nodes = [chunks[s * (k + m) + j]["datanodes"][0]["name"] for j in range(k + m)]
            distinct &= len(set(nodes)) == len(nodes)
        for shard, a in zip(shards, chunks):
            dn = a["datanodes"][0]
            sha = hashlib.sha256(shard).hexdigest()
            r = self.s.put(dn["url"] + f"/chunk/{a['chunk_id']}", data=shard, timeout=15, headers={"X-Checksum": sha})
            r.raise_for_status()
            self.stats["shards_written"] += 1
            self.stats["bytes_written"] += len(shard)
            meta.append({"chunk_id": a["chunk_id"], "size": len(shard), "checksum": sha, "holders": [dn["name"]], "want": 1})
        self.s.post(self.nn + "/commit", json={"path": path, "chunks": meta}, timeout=10).raise_for_status()
        self.meta.put(path + ".ec", json.dumps({"k": k, "m": m, "shard_size": ss, "length": len(data), "stripes": n_stripes}).encode())
        return {"stripes": n_stripes, "shards": len(shards), "distinct_nodes_per_stripe": distinct}

    # ------------------------------------------------------------------ read
    def _layout(self, path):
        info = json.loads(self.meta.get(path + ".ec"))
        loc = self.s.get(self.nn + "/locate", params={"path": path}, timeout=10)
        loc.raise_for_status()
        return info, loc.json()["chunks"]

    def _fetch(self, chunk):
        """Return verified shard bytes or None (node dead, shard missing or corrupt)."""
        for rep in chunk["replicas"]:
            try:
                r = self.s.get(rep["url"] + f"/chunk/{chunk['chunk_id']}", timeout=5)
            except requests.RequestException:
                continue
            if r.status_code == 200 and hashlib.sha256(r.content).hexdigest() == chunk["checksum"]:
                self.stats["shards_read"] += 1
                self.stats["bytes_read"] += len(r.content)
                return r.content
            self.stats["checksum_errors"] += 1
        return None

    def get(self, path):
        info, chunks = self._layout(path)
        k, m = info["k"], info["m"]
        out = []
        for s in range(info["stripes"]):
            group = chunks[s * (k + m):(s + 1) * (k + m)]
            got = {}
            for j in range(k):                                     # fast path: the k data shards
                b = self._fetch(group[j])
                if b is not None:
                    got[j] = b
            degraded = len(got) < k
            if degraded:
                for j in range(k, k + m):                          # degraded read: pull parity until we have k shards
                    if len(got) >= k:
                        break
                    b = self._fetch(group[j])
                    if b is not None:
                        got[j] = b
            if len(got) < k:
                self.stats["stripes_unreadable"] += 1
                raise IOError(f"stripe {s} of {path}: only {len(got)} of the {k} shards needed are reachable")
            if degraded:
                self.stats["degraded_stripes"] += 1
                t0 = time.perf_counter()
                parts = erasure.decode(got, k, m)
                self.stats["decode_s"] += time.perf_counter() - t0
            else:
                parts = [got[j] for j in range(k)]
            out.append(b"".join(parts))
        return b"".join(out)[:info["length"]]

    # ------------------------------------------------------------------ repair
    def repair(self, path, live_nodes):
        """live_nodes: {datanode name: base url} of nodes that are up. Rebuilds every shard that has no live replica.
        Returns traffic and time. Metadata is re-committed so later reads find the new shard."""
        t0 = time.perf_counter()
        info, chunks = self._layout(path)
        k, m = info["k"], info["m"]
        read0, written0 = self.stats["bytes_read"], self.stats["bytes_written"]
        rebuilt = 0
        new_holders = {}
        for s in range(info["stripes"]):
            group = chunks[s * (k + m):(s + 1) * (k + m)]
            missing = [j for j, c in enumerate(group) if not c["replicas"]]
            if not missing:
                continue
            got = {}
            for j, c in enumerate(group):
                if len(got) >= k:
                    break
                if c["replicas"]:
                    b = self._fetch(c)
                    if b is not None:
                        got[j] = b
            if len(got) < k:
                raise IOError(f"stripe {s}: cannot repair, only {len(got)} shards survive")
            data_shards = erasure.decode(got, k, m)
            full = data_shards + erasure.encode(data_shards, m)
            used = {c["replicas"][0]["name"] for c in group if c["replicas"]}
            for j in missing:
                target = next((n for n in sorted(live_nodes) if n not in used), None)
                if target is None:
                    raise IOError("no free live node for the rebuilt shard")
                used.add(target)
                r = self.s.put(live_nodes[target] + f"/chunk/{group[j]['chunk_id']}", data=full[j], timeout=15,
                               headers={"X-Checksum": group[j]["checksum"]})
                r.raise_for_status()
                self.stats["bytes_written"] += len(full[j])
                new_holders[group[j]["chunk_id"]] = target
                rebuilt += 1
        meta = []
        for c in chunks:
            holders = [r["name"] for r in c["replicas"]] or ([new_holders[c["chunk_id"]]] if c["chunk_id"] in new_holders else [])
            meta.append({"chunk_id": c["chunk_id"], "size": c["size"], "checksum": c["checksum"], "holders": holders, "want": 1})
        self.s.post(self.nn + "/commit", json={"path": path, "chunks": meta}, timeout=10).raise_for_status()
        return {"shards_rebuilt": rebuilt, "bytes_read": self.stats["bytes_read"] - read0, "bytes_written": self.stats["bytes_written"] - written0,
                "seconds": round(time.perf_counter() - t0, 3)}
