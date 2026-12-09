#!python3

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

import chdb

# EXCHANGE TABLES, CREATE OR REPLACE of an existing table or view and the refresh of a
# refreshable view without APPEND all swap the metadata files of two tables. Linux and macOS
# swap them with one system call. Windows has none, so there DiskLocal::renameExchange swaps
# them under a journal, which the next start completes if a crash interrupts the swap.


def scalar(conn, sql):
    return str(conn.query(sql, "TSV")).strip()


def create_tables(conn):
    conn.query("CREATE DATABASE IF NOT EXISTS db ENGINE = Atomic")
    conn.query("CREATE DATABASE IF NOT EXISTS other ENGINE = Atomic")
    conn.query("CREATE TABLE db.a (v String) ENGINE = MergeTree ORDER BY v")
    conn.query("CREATE TABLE db.b (v String) ENGINE = MergeTree ORDER BY v")
    conn.query("CREATE TABLE other.c (v String) ENGINE = MergeTree ORDER BY v")
    conn.query("INSERT INTO db.a VALUES ('from a')")
    conn.query("INSERT INTO db.b VALUES ('from b')")
    conn.query("INSERT INTO other.c VALUES ('from c')")


class TableExchangeTestCase(unittest.TestCase):
    def setUp(self):
        self.path = tempfile.mkdtemp(prefix="chdb_exchange_")

    def tearDown(self):
        shutil.rmtree(self.path, ignore_errors=True)

    def connect(self):
        return chdb.connect(self.path)

    def assertTables(self, expected):
        conn = self.connect()
        try:
            for table, value in expected.items():
                self.assertEqual(scalar(conn, f"SELECT v FROM {table}"), value, table)
        finally:
            conn.close()


class TestTableExchange(TableExchangeTestCase):
    def test_exchange_tables(self):
        conn = self.connect()
        try:
            create_tables(conn)
            conn.query("EXCHANGE TABLES db.a AND db.b")
            self.assertEqual(scalar(conn, "SELECT v FROM db.a"), "from b")
            self.assertEqual(scalar(conn, "SELECT v FROM db.b"), "from a")
        finally:
            conn.close()
        # The swapped metadata files are what the next start reads.
        self.assertTables({"db.a": "from b", "db.b": "from a"})

    def test_exchange_tables_across_databases(self):
        conn = self.connect()
        try:
            create_tables(conn)
            conn.query("EXCHANGE TABLES db.a AND other.c")
        finally:
            conn.close()
        self.assertTables({"db.a": "from c", "other.c": "from a", "db.b": "from b"})

    def test_create_or_replace(self):
        conn = self.connect()
        try:
            create_tables(conn)
            conn.query("CREATE OR REPLACE VIEW db.view AS SELECT 1 AS x")
            conn.query("CREATE OR REPLACE VIEW db.view AS SELECT 2 AS x")
            self.assertEqual(scalar(conn, "SELECT x FROM db.view"), "2")
            conn.query("CREATE OR REPLACE TABLE db.a (v String) ENGINE = MergeTree ORDER BY v")
            conn.query("INSERT INTO db.a VALUES ('replaced')")
        finally:
            conn.close()
        self.assertTables({"db.a": "replaced", "db.b": "from b"})

    def test_refreshable_view_without_append(self):
        conn = self.connect()
        try:
            conn.query("CREATE DATABASE db ENGINE = Atomic")
            conn.query("CREATE TABLE db.target (x UInt64) ENGINE = MergeTree ORDER BY x")
            conn.query(
                "CREATE MATERIALIZED VIEW db.mv REFRESH EVERY 1 HOUR TO db.target "
                "AS SELECT number AS x FROM numbers(3)"
            )
            # Each refresh fills a new table and exchanges it with the target, so the rows are
            # replaced rather than appended.
            for _ in range(2):
                conn.query("SYSTEM REFRESH VIEW db.mv")
                conn.query("SYSTEM WAIT VIEW db.mv")
                self.assertEqual(scalar(conn, "SELECT count(), sum(x) FROM db.target"), "3\t3")
        finally:
            conn.close()


CHILD_EXCHANGE_WITH_FAIL_POINT = """
import sys, chdb
conn = chdb.connect(sys.argv[1])
conn.query("SYSTEM ENABLE FAILPOINT " + sys.argv[2])
try:
    conn.query("EXCHANGE TABLES db.a AND db.b")
except Exception as exc:
    print(exc, flush=True)
    sys.exit(3)
print("exchanged", flush=True)
"""


@unittest.skipUnless(sys.platform == "win32", "the journaled exchange is the Windows one")
class TestTableExchangeJournal(TableExchangeTestCase):
    def journals(self):
        journal_dir = os.path.join(self.path, "exchange_journal")
        return os.listdir(journal_dir) if os.path.isdir(journal_dir) else []

    def exchange_with_fail_point(self, fail_point):
        conn = self.connect()
        try:
            create_tables(conn)
        finally:
            conn.close()
        return subprocess.run(
            [sys.executable, "-c", CHILD_EXCHANGE_WITH_FAIL_POINT, self.path, fail_point],
            capture_output=True,
            text=True,
            errors="replace",
            timeout=120,
        )

    def test_crash_between_the_files_is_completed_on_start(self):
        child = self.exchange_with_fail_point("rename_exchange_exit_after_first_file")
        # The fail point ends the process after the first file is replaced: both metadata files
        # now name table b, and only the journal knows what a holds.
        self.assertEqual(child.returncode, 1, child.stdout + child.stderr)
        self.assertEqual(len(self.journals()), 1, child.stdout + child.stderr)
        self.assertTables({"db.a": "from b", "db.b": "from a", "other.c": "from c"})
        self.assertEqual(self.journals(), [])

    def test_error_between_the_files_is_undone(self):
        child = self.exchange_with_fail_point("rename_exchange_fail_after_first_file")
        self.assertEqual(child.returncode, 3, child.stdout + child.stderr)
        self.assertIn("FAULT_INJECTED", child.stdout)
        self.assertEqual(self.journals(), [])
        self.assertTables({"db.a": "from a", "db.b": "from b"})


if __name__ == "__main__":
    unittest.main()
