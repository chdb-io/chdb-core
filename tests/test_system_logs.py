#!python3

import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest

import chdb
from chdb.state.sqlitelike import connect

QUERY_LOG_CONFIG = """<clickhouse>
    <query_log>
        <database>system</database>
        <table>query_log</table>
        <flush_interval_milliseconds>1000</flush_interval_milliseconds>
    </query_log>
    <processors_profile_log>
        <database>system</database>
        <table>processors_profile_log</table>
        <flush_interval_milliseconds>1000</flush_interval_milliseconds>
    </processors_profile_log>
</clickhouse>
"""

CUSTOM_TABLE_CONFIG = """<clickhouse>
    <query_log>
        <database>system</database>
        <table>my_query_log</table>
        <flush_interval_milliseconds>1000</flush_interval_milliseconds>
    </query_log>
</clickhouse>
"""

# text_log only receives anything if a real log channel raises the logger level,
# so give it a file to write to.
TEXT_LOG_CONFIG = """<clickhouse>
    <logger>
        <log>{log_path}</log>
        <async>false</async>
    </logger>
    <text_log>
        <database>system</database>
        <table>text_log</table>
        <flush_interval_milliseconds>1000</flush_interval_milliseconds>
    </text_log>
</clickhouse>
"""

LOGGER_LEVEL_CONFIG = """<clickhouse>
    <logger>
        <log>{log_path}</log>
        <level>information</level>
        <async>false</async>
    </logger>
</clickhouse>
"""


def scalar(conn, sql):
    return str(conn.query(sql, "CSV")).strip()


def system_database_engine(conn):
    return str(conn.query("SELECT engine FROM system.databases WHERE name = 'system'", "TSVRaw")).strip()


def keeper_available():
    path = tempfile.mkdtemp(prefix="chdb_keeper_probe_")
    try:
        chdb.connect(f"{path}?embedded_keeper=1").close()
        return True
    except Exception as exc:
        if "not available" in str(exc):
            return False
        raise
    finally:
        shutil.rmtree(path, ignore_errors=True)


class TestSystemLogs(unittest.TestCase):
    """System logs configured through a config file must be created and populated
    on the embedded engine, and the storage path must stay usable for the next
    engine (chdb-io/chdb-core#222)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "db")
        self.config = self.write_config("logs.xml", QUERY_LOG_CONFIG)

    def tearDown(self):
        self.tmp.cleanup()

    def write_config(self, name, body):
        path = os.path.join(self.tmp.name, name)
        with open(path, "w") as f:
            f.write(body)
        return path

    def write_sentinel(self, *parts):
        directory = os.path.join(self.db_path, *parts)
        os.makedirs(directory)
        path = os.path.join(directory, "sentinel.txt")
        with open(path, "w") as f:
            f.write("keep me")
        return path

    def run_marker_query(self, conn, marker):
        conn.query(f"SELECT '{marker}' AS m", "CSV")
        conn.query("SYSTEM FLUSH LOGS", "CSV")

    def finished_query(self, conn, marker, table="query_log"):
        # An exact match: with the history kept, the lookups of an earlier
        # engine are in the log too, and they contain the marker.
        return scalar(
            conn,
            f"SELECT query FROM system.{table} "
            f"WHERE type = 'QueryFinish' AND query = 'SELECT \\'{marker}\\' AS m'",
        )

    def test_query_log_records_the_query_that_was_run(self):
        conn = connect(f"{self.db_path}?config-file={self.config}")
        try:
            self.run_marker_query(conn, "MARKER_ONE")
            self.assertEqual(
                self.finished_query(conn, "MARKER_ONE"),
                "\"SELECT 'MARKER_ONE' AS m\"",
            )
        finally:
            conn.close()

    def test_processors_profile_log_is_populated(self):
        conn = connect(f"{self.db_path}?config-file={self.config}")
        try:
            conn.query("SELECT count() FROM numbers(1000)", "CSV")
            conn.query("SYSTEM FLUSH LOGS", "CSV")
            self.assertGreater(
                int(scalar(conn, "SELECT count() FROM system.processors_profile_log")),
                0,
            )
        finally:
            conn.close()

    def test_query_log_history_survives_a_second_engine_on_the_same_path(self):
        """With system logs enabled on a persistent path the system database is
        persistent, so the next engine keeps the flushed rows and logs on top of
        them (chdb-io/chdb-core#365)."""
        first = connect(f"{self.db_path}?config-file={self.config}")
        try:
            self.assertEqual(system_database_engine(first), "Atomic")
            self.run_marker_query(first, "MARKER_FIRST")
            self.assertEqual(
                self.finished_query(first, "MARKER_FIRST"),
                "\"SELECT 'MARKER_FIRST' AS m\"",
            )
        finally:
            first.close()

        second = connect(f"{self.db_path}?config-file={self.config}")
        try:
            self.assertEqual(system_database_engine(second), "Atomic")
            self.run_marker_query(second, "MARKER_SECOND")
            self.assertEqual(
                self.finished_query(second, "MARKER_FIRST"),
                "\"SELECT 'MARKER_FIRST' AS m\"",
            )
            self.assertEqual(
                self.finished_query(second, "MARKER_SECOND"),
                "\"SELECT 'MARKER_SECOND' AS m\"",
            )
            self.assertGreater(
                int(scalar(second, "SELECT count() FROM system.processors_profile_log")),
                0,
            )
        finally:
            second.close()

    def test_query_log_history_survives_the_process(self):
        script = textwrap.dedent(
            """
            import sys
            from chdb.state.sqlitelike import connect

            conn = connect(sys.argv[1])
            conn.query("SELECT 1 SETTINGS log_comment = 'MARKER_PROCESS'", "CSV")
            conn.query("SYSTEM FLUSH LOGS", "CSV")
            conn.close()
            """
        )
        subprocess.run(
            [sys.executable, "-c", script, f"{self.db_path}?config-file={self.config}"],
            check=True,
            timeout=120,
        )

        conn = connect(f"{self.db_path}?config-file={self.config}")
        try:
            self.assertEqual(
                scalar(
                    conn,
                    "SELECT count() FROM system.query_log "
                    "WHERE type = 'QueryFinish' AND log_comment = 'MARKER_PROCESS'",
                ),
                "1",
            )
        finally:
            conn.close()

    def test_history_is_readable_without_enabling_system_logs(self):
        first = connect(f"{self.db_path}?config-file={self.config}")
        try:
            self.run_marker_query(first, "MARKER_KEPT")
        finally:
            first.close()

        second = connect(self.db_path)
        try:
            self.assertEqual(system_database_engine(second), "Atomic")
            self.assertEqual(
                self.finished_query(second, "MARKER_KEPT"),
                "\"SELECT 'MARKER_KEPT' AS m\"",
            )
            # Nothing is collected without the config.
            self.run_marker_query(second, "MARKER_UNLOGGED")
            self.assertEqual(self.finished_query(second, "MARKER_UNLOGGED"), "")
        finally:
            second.close()

    @unittest.skipUnless(keeper_available(), "chDB was built without the embedded Keeper")
    def test_history_survives_with_the_embedded_keeper(self):
        dsn = f"{self.db_path}?config-file={self.config}&embedded_keeper=1"
        first = connect(dsn)
        try:
            first.query("CREATE DATABASE app")
            first.query(
                "CREATE TABLE app.kv (k String, v String) ENGINE = KeeperMap('/kv') PRIMARY KEY k"
            )
            first.query("INSERT INTO app.kv VALUES ('a', 'b')")
            first.query("CREATE TABLE app.t (a UInt64) ENGINE = MergeTree ORDER BY a")
            first.query("INSERT INTO app.t SELECT number FROM numbers(10)")
            self.run_marker_query(first, "MARKER_KEEPER")
        finally:
            first.close()

        second = connect(dsn)
        try:
            self.assertEqual(
                self.finished_query(second, "MARKER_KEEPER"),
                "\"SELECT 'MARKER_KEEPER' AS m\"",
            )
            self.assertEqual(scalar(second, "SELECT v FROM app.kv WHERE k = 'a'"), '"b"')
            self.assertEqual(scalar(second, "SELECT count() FROM app.t"), "10")
        finally:
            second.close()

    def test_leftover_of_the_configured_log_is_replaced_by_a_persistent_table(self):
        """An older version left the data of the configured log in a real
        directory whose metadata is lost: it goes, as it did before, and the
        system database becomes persistent."""
        leftover = self.write_sentinel("data", "system", "query_log")

        conn = connect(f"{self.db_path}?config-file={self.config}")
        try:
            self.assertEqual(system_database_engine(conn), "Atomic")
            self.run_marker_query(conn, "MARKER_UPGRADED")
        finally:
            conn.close()
        self.assertFalse(os.path.exists(leftover))

        conn = connect(f"{self.db_path}?config-file={self.config}")
        try:
            self.assertEqual(
                self.finished_query(conn, "MARKER_UPGRADED"),
                "\"SELECT 'MARKER_UPGRADED' AS m\"",
            )
        finally:
            conn.close()

    def test_cleanup_only_touches_the_configured_log_table(self):
        """The config names my_query_log, so only that directory may be removed;
        a directory named after the default table must be left alone, and
        because the system database cannot become persistent with it in place,
        the system database stays in memory."""
        config = self.write_config("custom.xml", CUSTOM_TABLE_CONFIG)
        configured = self.write_sentinel("data", "system", "my_query_log")
        unconfigured = self.write_sentinel("data", "system", "query_log")

        conn = connect(f"{self.db_path}?config-file={config}")
        try:
            self.assertEqual(system_database_engine(conn), "Memory")
            self.run_marker_query(conn, "MARKER_CUSTOM")
            self.assertEqual(
                self.finished_query(conn, "MARKER_CUSTOM", table="my_query_log"),
                "\"SELECT 'MARKER_CUSTOM' AS m\"",
            )
        finally:
            conn.close()

        self.assertFalse(os.path.exists(configured))
        self.assertTrue(os.path.exists(unconfigured))
        with open(unconfigured) as f:
            self.assertEqual(f.read(), "keep me")
        self.assertFalse(os.path.exists(os.path.join(self.db_path, "metadata", "system.sql")))

    def test_temporary_engine_keeps_an_in_memory_system_database(self):
        conn = connect(f":memory:?config-file={self.config}")
        try:
            self.run_marker_query(conn, "MARKER_TEMP")
            self.assertEqual(system_database_engine(conn), "Memory")
            self.assertEqual(
                self.finished_query(conn, "MARKER_TEMP"),
                "\"SELECT 'MARKER_TEMP' AS m\"",
            )
        finally:
            conn.close()

    def test_config_file_logger_level_is_honoured(self):
        """<logger><level> from the config file used to be overwritten with
        trace, so every query wrote its Debug and Trace messages to the log."""
        log_path = os.path.join(self.tmp.name, "chdb.log")
        config = self.write_config("level.xml", LOGGER_LEVEL_CONFIG.format(log_path=log_path))
        conn = connect(f"{self.db_path}?config-file={config}")
        try:
            conn.query("CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a")
            conn.query("INSERT INTO t SELECT number FROM numbers(1000)")
            conn.query("SELECT sum(a) FROM t", "CSV")
        finally:
            conn.close()

        with open(log_path) as f:
            levels = {line.split("<", 1)[1].split(">", 1)[0] for line in f if "> " in line and "<" in line}
        self.assertTrue(levels, "nothing was logged")
        self.assertFalse(levels & {"Trace", "Debug", "Test"}, levels)

    def test_explicit_log_level_wins_over_config_file(self):
        log_path = os.path.join(self.tmp.name, "chdb.log")
        config = self.write_config("level.xml", LOGGER_LEVEL_CONFIG.format(log_path=log_path))
        conn = connect(f"{self.db_path}?config-file={config}&log-level=debug")
        try:
            conn.query("SELECT 1", "CSV")
        finally:
            conn.close()

        with open(log_path) as f:
            self.assertTrue(any("<Debug>" in line for line in f))

    def test_text_log_works_in_a_second_engine_in_the_same_process(self):
        """text_log's queue is a process-wide static; its shutdown latch and its
        flush bookkeeping used to survive into the next engine, which made
        SYSTEM FLUSH LOGS fail with ABORTED and left the table uncreated."""
        log_path = os.path.join(self.tmp.name, "clickhouse.log")
        config = self.write_config(
            "text.xml", TEXT_LOG_CONFIG.format(log_path=log_path)
        )

        first = connect(f"{self.db_path}?config-file={config}")
        try:
            first.query("SELECT 'MARKER_TEXT_FIRST' AS m", "CSV")
            first.query("SYSTEM FLUSH LOGS", "CSV")
        finally:
            first.close()

        second = connect(f"{self.db_path}?config-file={config}")
        try:
            second.query("SELECT 'MARKER_TEXT_SECOND' AS m", "CSV")
            # Used to raise "Shutdown has been called" (ABORTED).
            second.query("SYSTEM FLUSH LOGS", "CSV")
            self.assertEqual(scalar(second, "EXISTS TABLE system.text_log"), "1")
            # And the new engine's messages really reach the new consumer.
            self.assertGreater(
                int(scalar(second, "SELECT count() FROM system.text_log")), 0
            )
        finally:
            second.close()

    def test_no_system_logs_without_a_config_file(self):
        conn = connect(self.db_path)
        try:
            self.run_marker_query(conn, "MARKER_NONE")
            self.assertEqual(scalar(conn, "EXISTS TABLE system.query_log"), "0")
            self.assertEqual(system_database_engine(conn), "Memory")
        finally:
            conn.close()

    def test_config_discovered_from_the_working_directory_does_not_arm_logs(self):
        """An embedded engine must not spawn flush threads because of a config
        file that happens to sit in the host process' working directory."""
        self.write_config("config.xml", QUERY_LOG_CONFIG)
        cwd = os.getcwd()
        os.chdir(self.tmp.name)
        try:
            conn = connect(self.db_path)
            try:
                # SYSTEM FLUSH LOGS forces table creation when logs are armed, so
                # this assertion can actually fail if the discovery armed them.
                self.run_marker_query(conn, "MARKER_CWD")
                self.assertEqual(scalar(conn, "EXISTS TABLE system.query_log"), "0")
                self.assertEqual(system_database_engine(conn), "Memory")
            finally:
                conn.close()
        finally:
            os.chdir(cwd)


if __name__ == "__main__":
    unittest.main()
