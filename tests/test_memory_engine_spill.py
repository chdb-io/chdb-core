#!python3

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

# Since #347 an engine that `chdb.query()`, `connect(":memory:")`, `Session()` or a path connection starts
# creates its temporary directory only when something spills (setupTmpPath in Context.cpp). Every spill
# writes through TemporaryFileOnLocalDisk, which did not create the directory, so external aggregation,
# sorting, DISTINCT, IN sets, LIMIT BY and joins, vertical merges and the backup of a Memory table failed
# with "Cannot open file .../tmp/tmp...: No such file or directory". Each case runs in a fresh process,
# so no earlier case can have created the directory for it.
SPILL = "max_bytes_before_external_{0} = 1000000, max_bytes_ratio_before_external_{0} = 0"
QUERIES = {
    "group_by": (
        "SELECT count() FROM (SELECT number % 500000 AS k, count() FROM numbers(2000000) GROUP BY k) "
        "SETTINGS " + SPILL.format("group_by"),
        "500000",
    ),
    "sort": (
        "SELECT sum(x) FROM (SELECT number AS x FROM numbers(3000000) ORDER BY x DESC LIMIT 2999999) "
        "SETTINGS " + SPILL.format("sort"),
        "4499998500000",
    ),
    "distinct": (
        "SELECT count() FROM (SELECT DISTINCT number FROM numbers(3000000)) SETTINGS " + SPILL.format("distinct"),
        "3000000",
    ),
    "in_set": (
        "SELECT count() FROM numbers(3000000) WHERE number IN (SELECT number * 2 FROM numbers(3000000)) "
        "SETTINGS " + SPILL.format("set"),
        "1500000",
    ),
    "limit_by": (
        "SELECT count() FROM (SELECT number FROM numbers(3000000) LIMIT 1 BY number) "
        "SETTINGS " + SPILL.format("limit_by"),
        "3000000",
    ),
    "hash_join": (
        "SELECT count() FROM numbers(2000000) AS a JOIN (SELECT number FROM numbers(1000000)) AS b "
        "ON a.number = b.number SETTINGS " + SPILL.format("join"),
        "1000000",
    ),
    "partial_merge_join": (
        "SELECT count() FROM numbers(2000000) AS a JOIN numbers(1000000) AS b ON a.number = b.number "
        "SETTINGS join_algorithm = 'partial_merge', max_bytes_in_join = 1000000",
        "1000000",
    ),
}
SPILLED_FILES = "SELECT value FROM system.events WHERE event = 'ExternalProcessingFilesTotal'"
VERTICAL_MERGE = [
    "CREATE TABLE vm (k UInt64, a UInt64, b String) ENGINE = MergeTree ORDER BY k "
    "SETTINGS vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1, "
    "min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0",
    "INSERT INTO vm SELECT number, number, toString(number) FROM numbers(100000)",
    "INSERT INTO vm SELECT number, number, toString(number) FROM numbers(100000)",
    "OPTIMIZE TABLE vm FINAL",
    "SELECT count(), (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'vm' AND active) FROM vm",
]
MEMORY_TABLE_BACKUP = [
    "CREATE TABLE mem (x UInt64) ENGINE = Memory",
    "INSERT INTO mem SELECT number FROM numbers(10)",
    "BACKUP TABLE mem TO File('mem')",
    "RESTORE TABLE mem AS mem2 FROM File('mem')",
    "SELECT count() FROM mem2",
]

# Runs the statements of argv[2] (JSON) on a fresh engine, opened as argv[1] says, and prints their
# results as JSON.
CHILD = """
import json
import sys

import chdb
import chdb.session

how, statements = sys.argv[1], json.loads(sys.argv[2])
if how == "query":
    run = chdb.query
elif how == "session":
    run = chdb.session.Session().query
else:
    run = chdb.connect(how).query
print(json.dumps([str(run(sql, "TSV")).strip() for sql in statements]))
"""


class TestMemoryEngineSpill(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.mkdtemp(prefix="chdb-spill-")

    def tearDown(self):
        shutil.rmtree(self.work, ignore_errors=True)

    def run_fresh(self, how, statements):
        proc = subprocess.run(
            [sys.executable, "-c", CHILD, how, json.dumps(statements)],
            capture_output=True, text=True, cwd=self.work, timeout=600,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(proc.stdout)

    def test_queries_spill(self):
        for name, (sql, expected) in QUERIES.items():
            with self.subTest(name):
                result, spilled_files = self.run_fresh("query", [sql, SPILLED_FILES])
                self.assertEqual(result, expected)
                self.assertGreater(int(spilled_files), 0, f"{name} did not spill")

    def test_group_by_spills_in_every_kind_of_connection(self):
        sql, expected = QUERIES["group_by"]
        for how in (":memory:", "session", os.path.join(self.work, "db")):
            with self.subTest(how):
                self.assertEqual(self.run_fresh(how, [sql, sql]), [expected, expected])

    def test_vertical_merge(self):
        for how in (":memory:", os.path.join(self.work, "db")):
            with self.subTest(how):
                self.assertEqual(self.run_fresh(how, VERTICAL_MERGE)[-1], "200000\t1")

    def test_memory_table_backup(self):
        backups = os.path.join(self.work, "backups")
        os.makedirs(backups)
        how = f":memory:?backups.allowed_path={backups}"
        self.assertEqual(self.run_fresh(how, MEMORY_TABLE_BACKUP)[-1], "10")


if __name__ == "__main__":
    unittest.main()
