#!python3
"""EXECUTE AS on the embedded engine (chdb-core #368).

Impersonation is off unless the configuration enables it, with `access_control_improvements.allow_impersonate_user`
or the top-level `allow_impersonate_user`. When it is on, `EXECUTE AS <user> <statement>` runs one statement as the
target user, under that user's grants, row policies and settings constraints, and the connection keeps its own user
and settings afterwards. The caller needs the IMPERSONATE grant, which a restricted connection never has.

Each test class boots its own engine from a config file, so run_all.py runs this module in its own process.
"""

import os
import shutil
import tempfile
import unittest

import chdb
import pandas as pd

USERS_XML = """<clickhouse>
    <profiles>
        <default/>
        <limited>
            <max_threads>2</max_threads>
            <constraints><max_threads><max>4</max></max_threads></constraints>
        </limited>
    </profiles>
    <quotas><default/></quotas>
    <users>
        <default>
            <password></password>
            <networks><ip>::/0</ip></networks>
            <profile>default</profile>
            <quota>default</quota>
            <grants>
                <query>GRANT SELECT, INSERT, CREATE, DROP, SHOW, TABLE ENGINE ON *.*</query>
                <query>GRANT READ, WRITE ON FILE</query>
                <query>GRANT IMPERSONATE ON alice</query>
                <query>GRANT IMPERSONATE ON ghost</query>
            </grants>
        </default>
        <alice>
            <password>alice_password</password>
            <networks><ip>::/0</ip></networks>
            <profile>limited</profile>
            <quota>default</quota>
            <grants>
                <query>GRANT SELECT ON default.t</query>
                <query>GRANT CREATE TEMPORARY TABLE ON *.*</query>
            </grants>
            <databases><default><t><filter>x = 1</filter></t></default></databases>
        </alice>
        <bob>
            <password></password>
            <networks><ip>::/0</ip></networks>
            <profile>default</profile>
            <quota>default</quota>
            <grants><query>GRANT SELECT ON *.*</query></grants>
        </bob>
    </users>
</clickhouse>
"""

DENIED = "ACCESS_DENIED"
WHO = "SELECT currentUser(), getSetting('max_threads'), count() FROM t"


def scalar(conn, sql):
    return str(conn.query(sql, "CSV")).strip()


def top_level(value):
    return f"<allow_impersonate_user>{value}</allow_impersonate_user>"


def improvements(value):
    return f"<access_control_improvements>{top_level(value)}</access_control_improvements>"


class _EngineWithConfig(unittest.TestCase):
    config_body = ""

    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp(prefix="chdb_execute_as_")
        users = os.path.join(cls.dir, "users.xml")
        with open(users, "w") as f:
            f.write(USERS_XML)
        cls.config = os.path.join(cls.dir, "config.xml")
        cls.write_config(cls.config_body)

    @classmethod
    def write_config(cls, body):
        with open(cls.config, "w") as f:
            f.write(f"<clickhouse><users_config>{os.path.join(cls.dir, 'users.xml')}</users_config>{body}</clickhouse>")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.dir, ignore_errors=True)

    def connect(self, options=""):
        conn = chdb.connect(f":memory:?config-file={self.config}{options}")
        self.addCleanup(conn.close)
        return conn


class TestExecuteAs(_EngineWithConfig):
    config_body = improvements(1)

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.conn = chdb.connect(f":memory:?config-file={cls.config}")
        try:
            cls.conn.query("CREATE TABLE t (x UInt8) ENGINE = Memory")
            cls.conn.query("CREATE TABLE u (x UInt8) ENGINE = Memory")
            cls.conn.query("INSERT INTO t VALUES (1), (2)")
        except Exception:
            cls.conn.close()
            raise

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()
        super().tearDownClass()

    def test_runs_as_the_target_user(self):
        self.assertEqual(scalar(self.conn, "EXECUTE AS alice SELECT currentUser(), count() FROM t"), '"alice",1')
        self.assertEqual(scalar(self.conn, "SELECT currentUser(), count() FROM t"), '"default",2')

    def test_target_user_grants(self):
        with self.assertRaisesRegex(Exception, DENIED):
            self.conn.query("EXECUTE AS alice SELECT count() FROM u")
        with self.assertRaisesRegex(Exception, DENIED):
            self.conn.query("EXECUTE AS alice INSERT INTO t SELECT 3")
        self.assertEqual(scalar(self.conn, "SELECT count() FROM t"), "2")

    def test_target_user_settings_and_constraints(self):
        self.assertEqual(scalar(self.conn, "EXECUTE AS alice SELECT getSetting('max_threads')"), "2")
        sql = "EXECUTE AS alice SELECT getSetting('max_threads') SETTINGS max_threads = 3"
        self.assertEqual(scalar(self.conn, sql), "3")
        with self.assertRaisesRegex(Exception, "SETTING_CONSTRAINT_VIOLATION"):
            self.conn.query("EXECUTE AS alice SELECT 1 SETTINGS max_threads = 8")
        # The caller's own settings go along, clamped to the target user's constraints.
        caller = self.connect()
        caller.query("SET max_threads = 16")
        self.assertEqual(scalar(caller, "EXECUTE AS alice SELECT getSetting('max_threads')"), "4")
        self.assertEqual(scalar(caller, "SELECT getSetting('max_threads')"), "16")

    def test_python_table_function(self):
        df = pd.DataFrame({"a": [1, 2, 3]})  # noqa: F841
        sql = "EXECUTE AS alice SELECT currentUser(), sum(a) FROM Python(df)"
        self.assertEqual(scalar(self.conn, sql), '"alice",6')

    def test_needs_the_impersonate_grant(self):
        for user in ["bob", "nobody"]:
            with self.subTest(user=user):
                with self.assertRaisesRegex(Exception, f"IMPERSONATE ON {user}.*{DENIED}"):
                    self.conn.query(f"EXECUTE AS {user} SELECT 1")

    def test_unknown_user(self):
        with self.assertRaisesRegex(Exception, "UNKNOWN_USER"):
            self.conn.query("EXECUTE AS ghost SELECT 1")

    def test_nothing_leaks_into_later_queries(self):
        before = scalar(self.conn, WHO)
        statements = [
            "EXECUTE AS alice SELECT count() FROM t",
            "EXECUTE AS alice SELECT getSetting('max_threads') SETTINGS max_threads = 3",
            "EXECUTE AS alice SELECT throwIf(1)",
            "EXECUTE AS alice SELECT count() FROM u",
            "EXECUTE AS alice SELECT 1 SETTINGS max_threads = 8",
            "EXECUTE AS alice SET max_threads = 3",
            "EXECUTE AS ghost SELECT 1",
        ]
        for sql in statements:
            with self.subTest(sql=sql):
                try:
                    self.conn.query(sql)
                except Exception:
                    pass
                self.assertEqual(scalar(self.conn, WHO), before)

    def test_session_form_switches_only_its_connection(self):
        other = self.connect()
        other.query("EXECUTE AS alice")
        self.assertEqual(scalar(other, "SELECT currentUser(), count() FROM t"), '"alice",1')
        self.assertEqual(scalar(self.conn, "SELECT currentUser(), count() FROM t"), '"default",2')

    def test_restricted_connection_cannot_impersonate(self):
        restricted = self.connect("&restrict_local_filesystem_access=1")
        for sql in ["EXECUTE AS alice SELECT 1", "EXECUTE AS default SELECT 1", "EXECUTE AS default"]:
            with self.subTest(sql=sql):
                with self.assertRaisesRegex(Exception, f"IMPERSONATE ON .*{DENIED}"):
                    restricted.query(sql)
        self.assertEqual(scalar(restricted, "SELECT currentUser()"), '"chdb_restricted_local_filesystem"')


class TestExecuteAsConfig(_EngineWithConfig):
    """Each subtest boots an engine with another config: no connection may stay open across them."""

    def check(self, config_body, enabled):
        self.write_config(config_body)
        conn = chdb.connect(f":memory:?config-file={self.config}")
        try:
            if enabled:
                self.assertEqual(scalar(conn, "EXECUTE AS alice SELECT currentUser()"), '"alice"')
            else:
                with self.assertRaisesRegex(Exception, "SUPPORT_IS_DISABLED"):
                    conn.query("EXECUTE AS alice SELECT currentUser()")
            self.assertEqual(scalar(conn, "SELECT currentUser()"), '"default"')
        finally:
            conn.close()

    def test_off_without_the_setting(self):
        self.check("", enabled=False)

    def test_top_level_setting(self):
        self.check(top_level(1), enabled=True)
        self.check(top_level(0), enabled=False)

    def test_access_control_improvements_wins(self):
        self.check(top_level(1) + improvements(0), enabled=False)
        self.check(top_level(0) + improvements(1), enabled=True)


if __name__ == "__main__":
    unittest.main()
