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

    @unittest.skipIf(
        sys.platform == "win32", "moves table directories by name, which Windows refuses while a file in them is open"
    )
    def test_file_table_in_a_memory_database(self):
        # A Memory database on a path keeps the data of each table in a directory named after the table. A File table
        # moves only its data file to its new name, and a MergeTree table its whole directory.
        conn = self.connect()
        try:
            conn.query("CREATE DATABASE mem ENGINE = Memory")
            conn.query("CREATE TABLE mem.mt (v String) ENGINE = MergeTree ORDER BY v")
            conn.query("CREATE TABLE mem.f (v String) ENGINE = File(TSV)")
            conn.query("INSERT INTO mem.mt VALUES ('from mt')")
            conn.query("INSERT INTO mem.f VALUES ('from f')")
            for mt, f in (("from f", "from mt"), ("from mt", "from f")):
                conn.query("EXCHANGE TABLES mem.mt AND mem.f")
                self.assertEqual(scalar(conn, "SELECT v FROM mem.mt"), mt)
                self.assertEqual(scalar(conn, "SELECT v FROM mem.f"), f)

            # The directory that a File table leaves is not in the way of a new table of its old name.
            conn.query("RENAME TABLE mem.f TO mem.g")
            conn.query("CREATE TABLE mem.f (v String) ENGINE = MergeTree ORDER BY v")
            self.assertEqual(scalar(conn, "SELECT v FROM mem.g"), "from f")
            conn.query("CREATE OR REPLACE TABLE mem.g (v String) ENGINE = MergeTree ORDER BY v")
            conn.query("INSERT INTO mem.g VALUES ('replaced')")
            self.assertEqual(scalar(conn, "SELECT v FROM mem.g"), "replaced")
        finally:
            conn.close()


CHILD_EXCHANGE_WITH_FAIL_POINT = """
import sys, chdb
conn = chdb.connect(sys.argv[1])
conn.query("SYSTEM ENABLE FAILPOINT " + sys.argv[2])
try:
    conn.query("EXCHANGE TABLES " + sys.argv[3])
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

    def exchange_with_fail_point(self, fail_point, tables="db.a AND db.b"):
        conn = self.connect()
        try:
            create_tables(conn)
            conn.query("CREATE TABLE a (v String) ENGINE = MergeTree ORDER BY v")
            conn.query("CREATE TABLE b (v String) ENGINE = MergeTree ORDER BY v")
            conn.query("INSERT INTO a VALUES ('from a')")
            conn.query("INSERT INTO b VALUES ('from b')")
        finally:
            conn.close()
        return subprocess.run(
            [sys.executable, "-c", CHILD_EXCHANGE_WITH_FAIL_POINT, self.path, fail_point, tables],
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

    def test_crash_in_the_default_database_is_completed_on_start(self):
        # The default database keeps its metadata under an absolute path, unlike the others.
        child = self.exchange_with_fail_point("rename_exchange_exit_after_first_file", "a AND b")
        self.assertEqual(child.returncode, 1, child.stdout + child.stderr)
        self.assertTables({"a": "from b", "b": "from a", "db.a": "from a"})
        self.assertEqual(self.journals(), [])

    def test_journal_that_cannot_be_removed_is_not_replayed(self):
        conn = self.connect()
        try:
            create_tables(conn)
            conn.query("SYSTEM ENABLE FAILPOINT rename_exchange_fail_to_remove_journal")
            conn.query("EXCHANGE TABLES db.a AND db.b")
            # The journal stays, voided by a marker.
            self.assertEqual(len(self.journals()), 2, self.journals())
            # Swapped back: a start that applied the first journal now would swap them once more.
            conn.query("EXCHANGE TABLES db.a AND db.b")
        finally:
            conn.close()
        self.assertTables({"db.a": "from a", "db.b": "from b"})
        self.assertEqual(self.journals(), [])

    def test_exchange_while_a_metadata_file_is_open(self):
        import ctypes
        from ctypes import wintypes

        if hasattr(ctypes.WinDLL("ntdll"), "wine_get_version"):
            self.skipTest("Wine does not replace an open file, not even with POSIX rename semantics")

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CreateFileW.restype = wintypes.HANDLE
        kernel32.CreateFileW.argtypes = [
            wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
        ]
        GENERIC_READ, OPEN_EXISTING = 0x80000000, 3
        SHARE_ALL = 0x1 | 0x2 | 0x4  # read, write, delete: how the engine opens its own files

        conn = self.connect()
        try:
            create_tables(conn)
            metadata = scalar(conn, "SELECT metadata_path FROM system.tables WHERE database = 'db' AND name = 'a'")
            metadata = os.path.join(self.path, metadata)
            # As while SHOW CREATE TABLE or system.tables reads it.
            handle = kernel32.CreateFileW(metadata, GENERIC_READ, SHARE_ALL, None, OPEN_EXISTING, 0, None)
            self.assertNotEqual(handle, wintypes.HANDLE(-1).value, ctypes.get_last_error())
            try:
                conn.query("EXCHANGE TABLES db.a AND db.b")
            finally:
                kernel32.CloseHandle(handle)
            self.assertEqual(scalar(conn, "SELECT v FROM db.a"), "from b")
        finally:
            conn.close()
        self.assertTables({"db.a": "from b", "db.b": "from a"})

    def test_error_between_the_files_is_undone(self):
        child = self.exchange_with_fail_point("rename_exchange_fail_after_first_file")
        self.assertEqual(child.returncode, 3, child.stdout + child.stderr)
        self.assertIn("FAULT_INJECTED", child.stdout)
        self.assertEqual(self.journals(), [])
        self.assertTables({"db.a": "from a", "db.b": "from b"})


if __name__ == "__main__":
    unittest.main()
