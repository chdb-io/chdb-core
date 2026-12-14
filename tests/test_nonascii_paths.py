#!python3

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

import chdb

# Non-ASCII names in a temporary directory, in a session's data directory and in filesystem().
# On Windows, std::filesystem::path used to read the UTF-8 strings of ClickHouse through the ANSI
# code page: filesystem() then missed every non-ASCII directory, and under the double-byte code pages
# of Chinese, Japanese and Korean Windows (936, 932, 949, 950) `import chdb` failed when %TEMP% held
# names like these. chdb/test_windows_wine.sh also runs this file under those code pages.
NAMES = ["王小明", "佐藤花子", "김민준", "陳大文", "José Müller"]

CHILD_IMPORT_WITH_TEMP = """
import os, sys
temp = sys.argv[1]
os.makedirs(temp, exist_ok=True)
os.environ["TEMP"] = os.environ["TMP"] = os.environ["TMPDIR"] = temp
import chdb
print(chdb.query("SELECT 1", "CSV").bytes().decode().strip())
"""


def scalar(conn, sql):
    return str(conn.query(sql, "TSV")).strip()


class TestNonAsciiPaths(unittest.TestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp(prefix="chdb_nonascii_")

    def tearDown(self):
        shutil.rmtree(self.base, ignore_errors=True)

    def test_import_with_a_non_ascii_temporary_directory(self):
        for name in NAMES:
            with self.subTest(name=name):
                child = subprocess.run(
                    [sys.executable, "-c", CHILD_IMPORT_WITH_TEMP, os.path.join(self.base, name, "Temp")],
                    capture_output=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=300,
                )
                self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
                self.assertEqual(child.stdout.strip().splitlines()[-1], "1")

    def test_session_in_a_non_ascii_directory(self):
        for name in NAMES:
            with self.subTest(name=name):
                path = os.path.join(self.base, name, "db")
                conn = chdb.connect(path)
                try:
                    conn.query("CREATE TABLE t (id UInt64, v String) ENGINE = MergeTree ORDER BY id")
                    conn.query("INSERT INTO t SELECT number, toString(number) FROM numbers(100)")
                    conn.query("INSERT INTO t SELECT number + 100, toString(number) FROM numbers(100)")
                    conn.query("OPTIMIZE TABLE t FINAL")
                    conn.query("ALTER TABLE t UPDATE v = 'x' WHERE id < 10 SETTINGS mutations_sync = 2")
                    self.assertEqual(scalar(conn, "SELECT count(), countIf(v = 'x') FROM t"), "200\t10")
                finally:
                    conn.close()
                conn = chdb.connect(path)
                try:
                    self.assertEqual(scalar(conn, "SELECT count() FROM t"), "200")
                finally:
                    conn.close()

    def test_filesystem_table_function(self):
        directory = os.path.join(self.base, "数据 ü")
        os.makedirs(directory)
        with open(os.path.join(directory, "表 1.csv"), "w", encoding="utf-8") as f:
            f.write("1,a\n")
        quoted = directory.replace("\\", "/").replace("'", "\\'")
        self.assertEqual(
            scalar(chdb, f"SELECT name FROM filesystem('{quoted}') WHERE type = 'regular'"),
            "表 1.csv",
        )


if __name__ == "__main__":
    unittest.main()
