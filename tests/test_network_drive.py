#!python3

import os
import shutil
import unittest
import uuid

import chdb

# A persistent session on a network drive. A share cannot flush a directory (FlushFileBuffers fails
# with ERROR_INVALID_FUNCTION), and the embedded Keeper's changelog used to throw for it from a
# background thread, which ended the process. CHDB_NETWORK_DRIVE_ROOT names a directory on such a
# drive; the Windows workflow maps a local SMB share for it, and without it the test is skipped.
ROOT = os.environ.get("CHDB_NETWORK_DRIVE_ROOT")


def scalar(conn, sql):
    return str(conn.query(sql, "TSV")).strip()


@unittest.skipUnless(ROOT, "CHDB_NETWORK_DRIVE_ROOT names no network drive")
class TestNetworkDrive(unittest.TestCase):
    def setUp(self):
        self.path = os.path.join(ROOT, f"chdb network drive {uuid.uuid4().hex[:8]}")

    def tearDown(self):
        shutil.rmtree(self.path, ignore_errors=True)

    def test_merge_tree_and_keeper_map(self):
        for _ in range(2):
            conn = chdb.connect(self.path + "?embedded_keeper=1")
            try:
                conn.query("CREATE TABLE IF NOT EXISTS t (id UInt64) ENGINE = MergeTree ORDER BY id")
                conn.query("CREATE TABLE IF NOT EXISTS kv (k String, v UInt64) ENGINE = KeeperMap('/kv') PRIMARY KEY k")
                conn.query("INSERT INTO t SELECT number FROM numbers(100)")
                conn.query("INSERT INTO kv SELECT toString(number), number FROM numbers(10)")
                conn.query("OPTIMIZE TABLE t FINAL")
            finally:
                conn.close()
        conn = chdb.connect(self.path + "?embedded_keeper=1")
        try:
            self.assertEqual(scalar(conn, "SELECT count() FROM t"), "200")
            self.assertEqual(scalar(conn, "SELECT count(), sum(v) FROM kv"), "10\t45")
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
