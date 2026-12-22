#!python3

import shutil
import tempfile
import time
import unittest

import chdb

# A connection's databases live in its chdb namespace: the catalog holds them as
# `__chdb_ns_<id>__<name>`, and a query resolves `db.t` in the namespace of its
# connection. A mutation runs in the background after the ALTER that submitted it
# returned, so it has to resolve the names of its commands in the table's namespace
# too. When it did not, a subquery, dictGet() or joinGet() in its commands failed on
# every part with "Database db does not exist" (or "Unknown table expression
# identifier 'default.u'"), and the failed mutation held back every later mutation
# of the table.


def keeper_available():
    path = tempfile.mkdtemp(prefix="chdb_mutation_ns_probe_")
    try:
        chdb.connect(f"{path}?embedded_keeper=1").close()
        return True
    except Exception as exc:
        if "not available" in str(exc):
            return False
        raise
    finally:
        shutil.rmtree(path, ignore_errors=True)


def function_available(name):
    conn = chdb.connect(":memory:")
    try:
        return str(conn.query(f"SELECT count() FROM system.functions WHERE name = '{name}'", "TSVRaw")).strip() == "1"
    finally:
        conn.close()


def fill(conn, db, drop_id=2):
    if db != "default":
        conn.query(f"CREATE DATABASE IF NOT EXISTS {db}")
    conn.query(f"CREATE TABLE {db}.drop_ids (id UInt8) ENGINE = MergeTree ORDER BY id")
    conn.query(f"INSERT INTO {db}.drop_ids VALUES ({drop_id})")
    conn.query(f"CREATE TABLE {db}.rename_ids (id UInt8) ENGINE = MergeTree ORDER BY id")
    conn.query(f"INSERT INTO {db}.rename_ids VALUES (3)")
    conn.query(f"CREATE TABLE {db}.t (id UInt8, v String) ENGINE = MergeTree ORDER BY id")
    conn.query(f"INSERT INTO {db}.t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")


def rows(conn, table):
    return str(conn.query(f"SELECT id, v FROM {table} ORDER BY id", "CSV")).strip().splitlines()


class TestMutationNamespace(unittest.TestCase):
    def path(self):
        # Cleanups run last in, first out: the connections opened on the directory close before it goes.
        path = tempfile.mkdtemp(prefix="chdb_mutation_ns_")
        self.addCleanup(shutil.rmtree, path, True)
        return path

    def connect(self, target):
        conn = chdb.connect(target)
        self.addCleanup(conn.close)
        return conn

    def check_subquery_mutations(self, conn, db):
        fill(conn, db)
        conn.query(f"ALTER TABLE {db}.t DELETE WHERE id IN (SELECT id FROM {db}.drop_ids) SETTINGS mutations_sync = 2")
        conn.query(f"ALTER TABLE {db}.t UPDATE v = 'z' WHERE id IN (SELECT id FROM {db}.rename_ids) SETTINGS mutations_sync = 2")
        # A lightweight delete runs as a mutation too (lightweight_delete_mode = 'alter_update').
        conn.query(f"DELETE FROM {db}.t WHERE id IN (SELECT id + 1 FROM {db}.rename_ids)")
        self.assertEqual(rows(conn, f"{db}.t"), ['1,"a"', '3,"z"'])

    def test_memory_connection(self):
        conn = self.connect(":memory:")
        for db in ("db", "default"):
            with self.subTest(db=db):
                self.check_subquery_mutations(conn, db)

    def test_path_connection(self):
        conn = self.connect(self.path())
        for db in ("db", "default"):
            with self.subTest(db=db):
                self.check_subquery_mutations(conn, db)

    @unittest.skipUnless(keeper_available(), "this build has no Keeper (NuRaft) support")
    def test_path_with_embedded_keeper(self):
        conn = self.connect(self.path() + "?embedded_keeper=1")
        self.check_subquery_mutations(conn, "db")

    def test_unqualified_subquery_table(self):
        # The ALTER qualifies `drop_ids` with the current database, `default`, which the mutation then
        # resolves in the namespace.
        conn = self.connect(self.path())
        fill(conn, "default")
        conn.query("ALTER TABLE t DELETE WHERE id IN (SELECT id FROM drop_ids) SETTINGS mutations_sync = 2")
        self.assertEqual(rows(conn, "t"), ['1,"a"', '3,"c"', '4,"d"'])

    @unittest.skipUnless(function_available("dictGet"), "this build has no dictGet() (chdb-core-lite)")
    def test_dictget(self):
        conn = self.connect(self.path())
        conn.query("CREATE DATABASE db")
        conn.query("CREATE TABLE db.names (id UInt64, name String) ENGINE = MergeTree ORDER BY id")
        conn.query("INSERT INTO db.names VALUES (1, 'one'), (2, 'two')")
        conn.query(
            "CREATE DICTIONARY db.d (id UInt64, name String) PRIMARY KEY id "
            "SOURCE(CLICKHOUSE(TABLE 'names' DB 'db')) LAYOUT(FLAT()) LIFETIME(0)"
        )
        conn.query("CREATE TABLE db.t (id UInt64, v String) ENGINE = MergeTree ORDER BY id")
        conn.query("INSERT INTO db.t VALUES (1, ''), (2, '')")
        conn.query("ALTER TABLE db.t UPDATE v = dictGet('db.d', 'name', id) WHERE 1 SETTINGS mutations_sync = 2")
        self.assertEqual(rows(conn, "db.t"), ['1,"one"', '2,"two"'])

    @unittest.skipUnless(function_available("joinGet"), "this build has no joinGet()")
    def test_joinget(self):
        conn = self.connect(self.path())
        conn.query("CREATE DATABASE db")
        conn.query("CREATE TABLE db.j (id UInt64, name String) ENGINE = Join(ANY, LEFT, id)")
        conn.query("INSERT INTO db.j VALUES (1, 'uno'), (2, 'dos')")
        conn.query("CREATE TABLE db.t (id UInt64, v String) ENGINE = MergeTree ORDER BY id")
        conn.query("INSERT INTO db.t VALUES (1, ''), (2, '')")
        conn.query("ALTER TABLE db.t UPDATE v = joinGet('db.j', 'name', id) WHERE 1 SETTINGS mutations_sync = 2")
        self.assertEqual(rows(conn, "db.t"), ['1,"uno"', '2,"dos"'])

    def test_sql_function(self):
        # The ALTER expands a SQL function of the connection before the mutation is stored; the mutation
        # keeps working now that it runs in the namespace that holds the function.
        conn = self.connect(self.path())
        conn.query("CREATE FUNCTION mutation_ns_plus_one AS (x) -> x + 1")
        conn.query("CREATE TABLE t (id UInt8, v UInt8) ENGINE = MergeTree ORDER BY id")
        conn.query("INSERT INTO t VALUES (1, 10), (2, 20)")
        conn.query("ALTER TABLE t UPDATE v = mutation_ns_plus_one(v) WHERE id = 1 SETTINGS mutations_sync = 2")
        self.assertEqual(str(conn.query("SELECT id, v FROM t ORDER BY id", "CSV")).strip().splitlines(), ["1,11", "2,20"])

    def test_each_connection_reads_its_own_tables(self):
        # Two directories with a database of the same name: each mutation reads the subquery's table of
        # its own connection.
        first = self.connect(self.path())
        second = self.connect(self.path())
        fill(first, "db", drop_id=2)
        fill(second, "db", drop_id=4)
        for conn in (first, second):
            conn.query("ALTER TABLE db.t DELETE WHERE id IN (SELECT id FROM db.drop_ids) SETTINGS mutations_sync = 2")
        self.assertEqual(rows(first, "db.t"), ['1,"a"', '3,"c"', '4,"d"'])
        self.assertEqual(rows(second, "db.t"), ['1,"a"', '2,"b"', '3,"c"'])

    def test_mutation_left_pending_runs_after_reopen(self):
        # A mutation the engine has not run when the directory closes is stored with the table, and runs
        # when the directory is opened again, in the namespace of that connection.
        path = self.path()
        mutations = (
            "SELECT countIf(NOT is_done), groupArray(latest_fail_reason) FROM system.mutations "
            "WHERE endsWith(database, 'reopen_db') AND table = 't'"
        )
        conn = chdb.connect(path)
        try:
            fill(conn, "reopen_db")
            conn.query("SYSTEM STOP MERGES reopen_db.t")
            conn.query(
                "ALTER TABLE reopen_db.t DELETE WHERE id IN (SELECT id FROM reopen_db.drop_ids) SETTINGS mutations_sync = 0"
            )
            self.assertEqual(str(conn.query(mutations, "TSVRaw")).strip(), "1\t['']")
        finally:
            conn.close()

        conn = self.connect(path)
        deadline = time.monotonic() + 60
        state = str(conn.query(mutations, "TSVRaw")).strip()
        while not state.startswith("0\t") and time.monotonic() < deadline:
            time.sleep(0.2)
            state = str(conn.query(mutations, "TSVRaw")).strip()
        self.assertEqual(state, "0\t['']")
        self.assertEqual(rows(conn, "reopen_db.t"), ['1,"a"', '3,"c"', '4,"d"'])

if __name__ == "__main__":
    unittest.main()
