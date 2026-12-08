#!python3
"""IVF vector search with the `ClusteredVectorMergeTree` engine (the port of ClickHouse#136143).

`CREATE TABLE` trains the centroids from a samples table, every inserted row gets the id of
its nearest centroid in the `cid` column, which leads the sorting key, and a query
`ORDER BY L2Distance(vec, <constant>) LIMIT k` reads only the `ivf_nprobe` nearest clusters.

A `WHERE` condition is a pre-filter: it is applied to the rows of the probed clusters before
the top k is taken, so the query returns k rows that all satisfy it whenever the probed
clusters hold that many. The tests compare the engine with a reference computed here.
"""

import json
import random
import shutil
import tempfile
import unittest

from chdb import session as chs

DIM = 8
K = 16  # trained centroids
NATURAL = 16  # natural clusters in the data
ROWS = 4000
TENANTS = 10
SETTINGS = "allow_experimental_clustered_vector_merge_tree = 1"


def float32(x):
    import struct

    return struct.unpack("f", struct.pack("f", x))[0]


def l2(a, b):
    return sum((x - y) * (x - y) for x, y in zip(a, b))


def literal(values):
    return "[" + ",".join(repr(v) for v in values) + "]"


def make_rows(seed):
    rng = random.Random(seed)
    centers = [[rng.uniform(-50, 50) for _ in range(DIM)] for _ in range(NATURAL)]
    rows = []
    for i in range(ROWS):
        c = centers[i % NATURAL]
        vec = [float32(x + rng.gauss(0, 1.5)) for x in c]
        rows.append({"id": i, "tenant": rng.randrange(TENANTS), "vec": vec})
    return centers, rows


def insert(sess, table, rows):
    sess.query("INSERT INTO %s FORMAT JSONEachRow\n" % table + "\n".join(json.dumps(r) for r in rows))


def create(sess, rows):
    sess.query("CREATE DATABASE IF NOT EXISTS ivf ENGINE = Atomic")
    sess.query("CREATE TABLE ivf.samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple()")
    insert(sess, "ivf.samples", [{"vec": r["vec"]} for r in rows[::2]])
    sess.query(
        "CREATE TABLE ivf.docs (id UInt64, tenant UInt32, vec Array(Float32))"
        " ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', %d, samples = 'ivf.samples',"
        "   clustering = hierarchicalKMeans(%d))"
        " ORDER BY id SETTINGS index_granularity = 64"
        " FORMAT Null SETTINGS %s" % (DIM, K, SETTINGS)
    )
    # Several parts, then a merge in a test, so the clusters span parts.
    for chunk in range(4):
        insert(sess, "ivf.docs", rows[chunk::4])


class TestClusteredVectorMergeTree(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.path = tempfile.mkdtemp(prefix="chdb_ivf_")
        cls.sess = chs.Session(cls.path)
        cls.centers, cls.rows = make_rows(7)
        cls.by_id = {r["id"]: r for r in cls.rows}
        create(cls.sess, cls.rows)

    @classmethod
    def tearDownClass(cls):
        cls.sess.close()
        shutil.rmtree(cls.path, ignore_errors=True)

    def select(self, sql, params=None, sess=None):
        raw = (sess or self.sess).query(sql, "JSONEachRow", params=params or {}).bytes()
        return [json.loads(line) for line in bytes(raw).splitlines() if line.strip()]

    def reference(self, q, k, keep=lambda r: True):
        """The exact top k of the rows that pass `keep`."""
        cand = [r for r in self.rows if keep(r)]
        cand.sort(key=lambda r: (l2(r["vec"], q), r["id"]))
        return [r["id"] for r in cand[:k]]

    def query_vec(self, i):
        rng = random.Random(100 + i)
        return [float32(x + rng.gauss(0, 1.0)) for x in self.centers[i % NATURAL]]

    def search(self, q, k, nprobe, where="", params=None):
        return [
            r["id"]
            for r in self.select(
                "SELECT id FROM ivf.docs %s ORDER BY L2Distance(vec, %s), id LIMIT %d SETTINGS ivf_nprobe = %d"
                % (where, literal(q), k, nprobe),
                params,
            )
        ]

    def test_columns_and_keys(self):
        cols = self.select(
            "SELECT name, is_in_sorting_key FROM system.columns WHERE database = 'ivf' AND table = 'docs' ORDER BY position"
        )
        self.assertIn({"name": "cid", "is_in_sorting_key": 1}, cols)
        key = self.select("SELECT sorting_key FROM system.tables WHERE database = 'ivf' AND name = 'docs'")
        self.assertTrue(key[0]["sorting_key"].startswith("cid"), key)
        self.assertEqual(self.select("SELECT count() AS c FROM ivf.docs")[0]["c"], ROWS)
        self.assertLessEqual(self.select("SELECT uniqExact(cid) AS c FROM ivf.docs")[0]["c"], K)

    def test_rewritten_to_nearest_clusters(self):
        q = self.query_vec(0)
        plan = self.select(
            "EXPLAIN indexes = 1 SELECT id FROM ivf.docs ORDER BY L2Distance(vec, %s) LIMIT 10 SETTINGS ivf_nprobe = 2"
            % literal(q)
        )
        text = "\n".join(r["explain"] for r in plan)
        self.assertRegex(text, r"cid in \d+-element set")

    def test_recall_without_filter(self):
        hits = total = 0
        for i in range(NATURAL):
            q = self.query_vec(i)
            got = self.search(q, 10, nprobe=4)
            self.assertEqual(len(got), 10)
            hits += len(set(got) & set(self.reference(q, 10)))
            total += 10
        self.assertGreaterEqual(hits / total, 0.95)

    def test_all_clusters_is_exact(self):
        for i in range(4):
            q = self.query_vec(i)
            self.assertEqual(self.search(q, 20, nprobe=K), self.reference(q, 20))

    def test_prefilter(self):
        """With a filter, the top k is taken from the rows that pass it."""
        for i in range(NATURAL):
            q = self.query_vec(i)
            t = i % TENANTS
            got = self.search(q, 10, nprobe=4, where="WHERE tenant = %d" % t)
            # All rows pass the filter, and there are k of them: the filter is applied before the LIMIT.
            self.assertEqual(len(got), 10, (i, got))
            self.assertTrue(all(self.by_id[x]["tenant"] == t for x in got))
            ref = self.reference(q, 10, lambda r: r["tenant"] == t)
            self.assertGreaterEqual(len(set(got) & set(ref)), 9, (i, got, ref))

    def test_prefilter_all_clusters_is_exact(self):
        for i in range(4):
            q = self.query_vec(i)
            allowed = {1, 3, 5}
            got = self.search(q, 25, nprobe=K, where="WHERE tenant IN (1, 3, 5)")
            self.assertEqual(got, self.reference(q, 25, lambda r: r["tenant"] in allowed))

    def test_selective_prefilter(self):
        """A filter that keeps few rows: every kept row of the probed clusters is returned, nothing else."""
        q = self.query_vec(3)
        allowed = {r["id"] for r in self.rows if r["id"] % 97 == 0}
        got = self.search(q, 50, nprobe=K, where="WHERE id % 97 = 0")
        self.assertEqual(got, self.reference(q, 50, lambda r: r["id"] in allowed))

    def test_prefilter_with_query_parameters(self):
        q = self.query_vec(5)
        rows = self.select(
            "SELECT id FROM ivf.docs WHERE tenant IN {tenants:Array(UInt32)}"
            " ORDER BY L2Distance(vec, {q:Array(Float32)}), id LIMIT {k:UInt32} SETTINGS ivf_nprobe = %d" % K,
            {"tenants": [2, 4], "q": q, "k": 15},
        )
        got = [r["id"] for r in rows]
        self.assertEqual(got, self.reference(q, 15, lambda r: r["tenant"] in (2, 4)))
        plan = self.select(
            "EXPLAIN indexes = 1 SELECT id FROM ivf.docs WHERE tenant IN {tenants:Array(UInt32)}"
            " ORDER BY L2Distance(vec, {q:Array(Float32)}) LIMIT 10 SETTINGS ivf_nprobe = 2",
            {"tenants": [2, 4], "q": q},
        )
        self.assertRegex("\n".join(r["explain"] for r in plan), r"cid in \d+-element set")

    def test_after_merge(self):
        self.sess.query("OPTIMIZE TABLE ivf.docs FINAL")
        q = self.query_vec(6)
        self.assertEqual(self.search(q, 20, nprobe=K, where="WHERE tenant = 6"),
                         self.reference(q, 20, lambda r: r["tenant"] == 6))


class TestClusteredVectorMergeTreeLifecycle(unittest.TestCase):
    def test_reopen_and_drop(self):
        path = tempfile.mkdtemp(prefix="chdb_ivf_reopen_")
        try:
            centers, rows = make_rows(11)
            sess = chs.Session(path)
            create(sess, rows)
            q = literal([float32(x) for x in centers[0]])
            sql = "SELECT id FROM ivf.docs WHERE tenant = 1 ORDER BY L2Distance(vec, %s), id LIMIT 10 SETTINGS ivf_nprobe = 4" % q
            before = bytes(sess.query(sql, "CSV").bytes())
            sess.close()

            sess = chs.Session(path)
            after = bytes(sess.query(sql, "CSV").bytes())
            self.assertEqual(before, after)
            self.assertEqual(len(after.splitlines()), 10)
            # New rows are assigned with the centroids loaded from disk.
            sess.query("INSERT INTO ivf.docs (id, tenant, vec) VALUES (100000, 1, %s)" % q)
            self.assertEqual(bytes(sess.query(sql, "CSV").bytes()).splitlines()[0], b"100000")

            sess.query("DROP TABLE ivf.docs SYNC")
            left = bytes(sess.query("SELECT name FROM system.tables WHERE database = 'ivf' ORDER BY name", "CSV").bytes())
            self.assertEqual(left.strip(), b'"samples"')
            dicts = bytes(sess.query("SELECT count() FROM system.dictionaries WHERE database = 'ivf'", "CSV").bytes())
            self.assertEqual(dicts.strip(), b"0")
            sess.close()
        finally:
            shutil.rmtree(path, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
