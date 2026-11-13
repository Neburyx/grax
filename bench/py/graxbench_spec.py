"""Shared client-side benchmark spec: the SplitMix64 key streams and the workload statement set.

Mirrors `bench/graxbench/src/lib.rs` exactly (`parity.py` asserts the two implementations agree), so
every engine is probed with the same node keys in the same order.

The statement variants are identified by `cap.a3.index_seek.inline_literal_equality`,
`cap.a3.index_seek.parameterized`, and `cap.a3.index_seek.pushed_where`; the generated report
provides their current matrix-derived status. Each workload retains both literal and parameterized
forms where the distinction is meaningful.
"""

import os

MASK64 = (1 << 64) - 1

COUNTRIES = ["US","CA","MX","BR","AR","GB","FR","DE","ES","IT",
             "SE","PL","IN","CN","JP","KR","AU","NZ","ZA","NG"]

SEED = 0x5EED123456789ABC

#: The dataset shape. Read from the environment so the loaders, the parity checker, the read clients
#: and the write clients in a single run cannot disagree about it -- a mismatch would silently probe
#: keys that do not exist, or predict neighbours the loaders never generated.
NODES = int(os.environ.get("GRAXBENCH_NODES", 10_000_000))
EDGES_PER_NODE = int(os.environ.get("GRAXBENCH_EPN", 4))

R16_SEED = 0x5EED_0000_0000_0016
R16_ROWS = 1_000
R16_SOURCE_START = 101_000_000
R16_DESTINATION_START = 101_001_000


def splitmix64(z):
    z = (z + 0x9E3779B97F4A7C15) & MASK64
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
    return z ^ (z >> 31)


def hash2(seed, domain, a):
    return splitmix64((seed ^ domain ^ splitmix64(a)) & MASK64)


def node_age(i, seed=SEED):
    return 18 + hash2(seed, 0xA1, i) % 63


def node_country(i, seed=SEED):
    return COUNTRIES[hash2(seed, 0xC0, i) % len(COUNTRIES)]


def edge_dst(i, j, nodes=NODES, seed=SEED, epn=EDGES_PER_NODE):
    if j + 1 < epn:
        raw = hash2(seed, 0xE0 ^ j, i) % nodes
    else:
        u = (hash2(seed, 0xF0, i) >> 11) / float(1 << 53)
        raw = min(int(u * u * nodes), nodes - 1)
    return (raw + 1) % nodes if raw == i else raw


def edge_weight(i, j, seed=SEED):
    return 1 + hash2(seed, 0x77, (i * 31 + j) & MASK64) % 100


def query_keys(stream, count, nodes=NODES, seed=SEED):
    """The exact key sequence `graxbench::query_keys` produces for the same stream id."""
    return [hash2(seed, 0x9000 ^ stream, t) % nodes for t in range(count)]


def r16_anchors():
    """The exact 2,000 untimed R16 anchor records, sources then destinations."""
    keys = list(range(R16_SOURCE_START, R16_SOURCE_START + R16_ROWS))
    keys += list(range(R16_DESTINATION_START, R16_DESTINATION_START + R16_ROWS))
    return [{"key": key, "name": f"p{key}", "age": node_age(key, R16_SEED),
             "country": node_country(key, R16_SEED)} for key in keys]


def r16_relationship_rows(count=R16_ROWS):
    """The frozen prefix of rows supplied to the timed R16 statement."""
    if type(count) is not int or count < 0 or count > R16_ROWS:
        raise ValueError("R16 row count exceeds the frozen sample")
    return [{"s": R16_SOURCE_START + offset,
             "d": R16_DESTINATION_START + offset,
             "w": edge_weight(R16_SOURCE_START + offset, 0, R16_SEED)}
            for offset in range(count)]


# ---------------------------------------------------------------------------------------------
# Workloads. Each entry maps a probe key to (statement, params) for a given engine dialect.
#   dialect "grax_literal"  - inline literal seek (`cap.a3.index_seek.inline_literal_equality`)
#   dialect "grax_param"    - parameterized fallback (`cap.a3.index_seek.parameterized`)
#   dialect "neo4j_param"   - parameterised, Neo4j's idiomatic indexed form
#   dialect "neo4j_literal" - inline literal, for a like-for-like text comparison with Grax
# ---------------------------------------------------------------------------------------------

def _pt(dialect, k):
    if dialect == "grax_literal":
        return f"MATCH (n:Person {{key: {k}}}) RETURN n.name AS name, n.age AS age", {}
    if dialect == "neo4j_literal":
        return f"MATCH (n:Person {{key: {k}}}) RETURN n.name AS name, n.age AS age", {}
    if dialect == "grax_param":
        return "MATCH (n:Person) WHERE n.key = $k RETURN n.name AS name, n.age AS age", {"k": k}
    return "MATCH (n:Person {key: $k}) RETURN n.name AS name, n.age AS age", {"k": k}


def _one_hop(dialect, k):
    if dialect.endswith("literal"):
        return f"MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person) RETURN b.key AS key", {}
    if dialect == "grax_param":
        return "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.key = $k RETURN b.key AS key", {"k": k}
    return "MATCH (a:Person {key: $k})-[:KNOWS]->(b:Person) RETURN b.key AS key", {"k": k}


def _two_hop(dialect, k):
    if dialect.endswith("literal"):
        return (f"MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) "
                "RETURN count(*) AS n"), {}
    return ("MATCH (a:Person {key: $k})-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) "
            "RETURN count(*) AS n"), {"k": k}


def _var_len(dialect, k):
    if dialect.endswith("literal"):
        return f"MATCH (a:Person {{key: {k}}})-[:KNOWS*1..3]->(b:Person) RETURN count(*) AS n", {}
    return "MATCH (a:Person {key: $k})-[:KNOWS*1..3]->(b:Person) RETURN count(*) AS n", {"k": k}


def _degree(dialect, k):
    if dialect.endswith("literal"):
        return f"MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person) RETURN count(*) AS n", {}
    return "MATCH (a:Person {key: $k})-[:KNOWS]->(b:Person) RETURN count(*) AS n", {"k": k}


def _country_count(dialect, k):
    c = COUNTRIES[k % len(COUNTRIES)]
    if dialect.endswith("literal"):
        return f"MATCH (n:Person) WHERE n.country = '{c}' RETURN count(*) AS n", {}
    return "MATCH (n:Person) WHERE n.country = $c RETURN count(*) AS n", {"c": c}


def _range_scan(dialect, k):
    """A 1000-key range; see `cap.a3.index_seek.range_prefix` for current support status."""
    lo, hi = k, k + 1000
    if dialect.endswith("literal"):
        return (f"MATCH (n:Person) WHERE n.key >= {lo} AND n.key < {hi} "
                "RETURN count(*) AS n"), {}
    return ("MATCH (n:Person) WHERE n.key >= $lo AND n.key < $hi RETURN count(*) AS n",
            {"lo": lo, "hi": hi})


WORKLOADS = {
    "point_lookup":   _pt,
    "one_hop":        _one_hop,
    "two_hop":        _two_hop,
    "var_len_1_3":    _var_len,
    "degree":         _degree,
    "country_count":  _country_count,
    "range_scan":     _range_scan,
}

#: Workloads that scan the whole label in at least one engine, so they run far fewer operations.
SCAN_WORKLOADS = {"country_count", "range_scan"}


def percentiles(samples_ms):
    """Nearest-rank percentiles over the full sample, matching `graxbench::Stats`."""
    s = sorted(samples_ms)
    def nth(q):
        # int(x + 0.5) is round-half-away-from-zero, matching Rust's `f64::round` in
        # `graxbench::Stats`. Python's built-in round() is banker's rounding and would pick a
        # neighbouring sample at exact .5 boundaries.
        return s[int((len(s) - 1) * q + 0.5)]
    return {
        "ops": len(s),
        "mean_ms": sum(s) / len(s),
        "p50_ms": nth(0.50),
        "p90_ms": nth(0.90),
        "p99_ms": nth(0.99),
        "max_ms": s[-1],
    }
