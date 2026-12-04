"""
Reed-Solomon erasure code over GF(2^8) (Milestone 12 extension).

    k data shards + m parity shards; ANY k of the k+m shards rebuild the data (an "MDS" code).
    Storage cost (k+m)/k  -- for k=3, m=2 that is 1.67x, against 3x for three full copies, yet both survive ANY 2 lost nodes.

The parity rows form a Cauchy matrix (every square sub-matrix of a Cauchy matrix is invertible, which is exactly the
property that makes any k shards sufficient).  Arithmetic uses the polynomial 0x11d and a 256x256 multiplication table
so a whole shard is encoded with numpy lookups instead of byte-by-byte Python.
"""
import numpy as np

_EXP = np.zeros(512, dtype=np.int32)
_LOG = np.zeros(256, dtype=np.int32)
_x = 1
for _i in range(255):
    _EXP[_i] = _x
    _LOG[_x] = _i
    _x <<= 1
    if _x & 0x100:
        _x ^= 0x11D
for _i in range(255, 512):
    _EXP[_i] = _EXP[_i - 255]

MUL = np.zeros((256, 256), dtype=np.uint8)           # MUL[a][b] = a*b in GF(256)
for _a in range(1, 256):
    MUL[_a, 1:] = _EXP[_LOG[_a] + _LOG[1:256]]


def gf_mul(a, b):
    return int(MUL[a][b])


def gf_inv(a):
    if a == 0:
        raise ZeroDivisionError("0 has no inverse in GF(256)")
    return int(_EXP[255 - _LOG[a]])


def cauchy(k, m):
    """m x k parity matrix: C[j][i] = 1 / (x_j + y_i) with x_j = k+j and y_i = i (all distinct, so x_j xor y_i != 0)."""
    if k + m > 256:
        raise ValueError("k+m must be <= 256")
    return [[gf_inv((k + j) ^ i) for i in range(k)] for j in range(m)]


def _generator_row(k, m, idx):
    """Row idx of the (k+m) x k generator matrix [I ; C]: shard idx = row . data shards."""
    if idx < k:
        return [1 if i == idx else 0 for i in range(k)]
    return cauchy(k, m)[idx - k]


def _invert(mat):
    """Gauss-Jordan inverse of a small square matrix over GF(256)."""
    n = len(mat)
    a = [row[:] + [1 if i == j else 0 for j in range(n)] for i, row in enumerate(mat)]
    for col in range(n):
        piv = next(r for r in range(col, n) if a[r][col])
        a[col], a[piv] = a[piv], a[col]
        inv = gf_inv(a[col][col])
        a[col] = [gf_mul(inv, v) for v in a[col]]
        for r in range(n):
            if r != col and a[r][col]:
                f = a[r][col]
                a[r] = [v ^ gf_mul(f, w) for v, w in zip(a[r], a[col])]
    return [row[n:] for row in a]


def _combine(coeffs, shards):
    """XOR over i of coeffs[i] * shards[i] (each shard a uint8 numpy array)."""
    acc = np.zeros_like(shards[0])
    for c, s in zip(coeffs, shards):
        if c == 1:
            acc ^= s
        elif c:
            acc ^= MUL[c][s]
    return acc


def encode(data_shards, m):
    """data_shards: k equal-length bytes objects -> m parity shards (bytes)."""
    k = len(data_shards)
    arr = [np.frombuffer(s, dtype=np.uint8) for s in data_shards]
    return [_combine(row, arr).tobytes() for row in cauchy(k, m)]


def decode(available, k, m):
    """available: {shard_index: bytes} with at least k entries (index < k = data, >= k = parity).
    Returns the k data shards as a list of bytes."""
    idx = sorted(available)[:k]
    if len(idx) < k:
        raise ValueError(f"need {k} shards, have {len(available)}")
    if idx == list(range(k)):                          # all data shards present: nothing to compute
        return [bytes(available[i]) for i in idx]
    inv = _invert([_generator_row(k, m, i) for i in idx])
    arr = [np.frombuffer(available[i], dtype=np.uint8) for i in idx]
    return [_combine(inv[r], arr).tobytes() for r in range(k)]


def make_shards(data, k, m, shard_size):
    """Split one stripe (<= k*shard_size bytes, zero padded) into k data shards and compute m parity shards."""
    data = data.ljust(k * shard_size, b"\0")
    shards = [data[i * shard_size:(i + 1) * shard_size] for i in range(k)]
    return shards + encode(shards, m)
