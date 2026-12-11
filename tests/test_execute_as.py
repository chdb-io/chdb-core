#!python3
"""EXECUTE AS and connection credentials on the embedded engine (chdb-core #368).

Impersonation is off unless the configuration enables it, with `access_control_improvements.allow_impersonate_user`
or the top-level `allow_impersonate_user`. When it is on, `EXECUTE AS <user> <statement>` runs one statement as the
target user, under that user's grants, row policies and settings constraints, and the connection keeps its own user
and settings afterwards. The caller needs the IMPERSONATE grant, and a restricted connection cannot impersonate at all.

A connection opened with the `user` or `password` option logs in as that user or fails; without them it runs as
`default`.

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
                <query>GRANT IMPERSONATE ON alice WITH GRANT OPTION</query>
                <query>GRANT IMPERSONATE ON carol</query>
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
        <carol>
            <password></password>
            <networks><ip>::/0</ip></networks>
            <profile>default</profile>
            <quota>default</quota>
            <grants><query>GRANT SELECT ON default.t</query></grants>
        </carol>
    </users>
</clickhouse>
"""

DENIED = "ACCESS_DENIED"
AUTH_FAILED = "AUTHENTICATION_FAILED"
RESTRICTED = "EXECUTE AS is not allowed: local filesystem access is restricted for this connection"
WHO = "SELECT currentUser(), getSetting('max_threads'), count() FROM t"
# `default` has no max_threads of its own, and the default depends on the machine.
WHO_COUNT = "SELECT currentUser(), count() FROM t"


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


class _EngineWithTables(_EngineWithConfig):
    """Keeps a `default` connection with tables t (rows 1 and 2) and u open for the class."""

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


class TestExecuteAs(_EngineWithTables):
    config_body = improvements(1)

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
        # Table functions need CREATE TEMPORARY TABLE, which carol lacks.
        with self.assertRaisesRegex(Exception, f"CREATE TEMPORARY TABLE.*{DENIED}"):
            self.conn.query("EXECUTE AS carol SELECT sum(a) FROM Python(df)")
        with self.assertRaisesRegex(Exception, "PY_OBJECT_NOT_FOUND"):
            self.conn.query("EXECUTE AS alice SELECT * FROM Python(no_such_df)")
        self.assertEqual(scalar(self.conn, "SELECT currentUser(), sum(a) FROM Python(df)"), '"default",6')

    def test_query_apis(self):
        frame = self.conn.query("EXECUTE AS alice SELECT currentUser() AS user, count() AS n FROM t", "DataFrame")
        self.assertEqual(frame.to_dict("records"), [{"user": "alice", "n": 1}])
        sql = "EXECUTE AS alice SELECT {offset:UInt8} + count() FROM t"
        self.assertEqual(str(self.conn.query(sql, "CSV", params={"offset": 5})).strip(), "6")
        cursor = self.conn.cursor()
        cursor.execute("EXECUTE AS alice SELECT currentUser(), count() FROM t")
        self.assertEqual(cursor.fetchall(), (("alice", 1),))
        cursor.close()

    def test_streaming_is_rejected(self):
        with self.assertRaisesRegex(Exception, "Streaming query is not supported"):
            for _ in self.conn.send_query("EXECUTE AS alice SELECT count() FROM t", "CSV"):
                pass
        with self.assertRaisesRegex(Exception, "send_insert requires an INSERT query"):
            self.conn.send_insert("EXECUTE AS alice INSERT INTO t", "CSV")
        self.assertEqual(scalar(self.conn, WHO_COUNT), '"default",2')

    def test_inline_insert_data_is_rejected(self):
        for sql in ["EXECUTE AS alice INSERT INTO t VALUES (1)", "EXECUTE AS alice INSERT INTO t FORMAT CSV 1"]:
            with self.subTest(sql=sql):
                with self.assertRaisesRegex(Exception, "SYNTAX_ERROR"):
                    self.conn.query(sql)
        self.assertEqual(scalar(self.conn, "SELECT count() FROM t"), "2")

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

    def test_statement_form_does_not_see_temporary_tables(self):
        conn = self.connect()
        conn.query("CREATE TEMPORARY TABLE tmp (x UInt8)")
        # The statement runs outside the connection's session, where its temporary tables live.
        with self.assertRaises(Exception):
            conn.query("EXECUTE AS alice SELECT count() FROM tmp")
        self.assertEqual(scalar(conn, "SELECT currentUser(), count() FROM tmp"), '"default",0')

    def test_session_form_switches_only_its_connection(self):
        other = self.connect()
        other.query("CREATE TEMPORARY TABLE tmp (x UInt8)")
        other.query("EXECUTE AS alice")
        self.assertEqual(scalar(other, "SELECT currentUser(), count() FROM t"), '"alice",1')
        self.assertEqual(scalar(other, "SELECT count() FROM tmp"), "0")
        self.assertEqual(scalar(other, "SELECT currentUser(), getSetting('max_threads')"), '"alice",2')
        # Her settings profile and constraints stay with the connection, and a SETTINGS clause still lasts one query.
        self.assertEqual(scalar(other, "SELECT getSetting('max_threads') SETTINGS max_threads = 3"), "3")
        self.assertEqual(scalar(other, "SELECT getSetting('max_threads')"), "2")
        with self.assertRaisesRegex(Exception, "SETTING_CONSTRAINT_VIOLATION"):
            other.query("SET max_threads = 8")
        # It lasts until the connection is closed: alice cannot impersonate anyone, not even default.
        with self.assertRaisesRegex(Exception, f"IMPERSONATE ON default.*{DENIED}"):
            other.query("EXECUTE AS default")
        self.assertEqual(scalar(self.conn, "SELECT currentUser(), count() FROM t"), '"default",2')
        self.assertEqual(scalar(self.connect(), "SELECT currentUser()"), '"default"')

    def test_session_form_clamps_the_caller_settings(self):
        other = self.connect()
        other.query("SET max_threads = 8")
        other.query("EXECUTE AS alice")
        self.assertEqual(scalar(other, "SELECT currentUser(), getSetting('max_threads')"), '"alice",4')

    def test_restricted_connection_cannot_impersonate(self):
        restricted = self.connect("&restrict_local_filesystem_access=1")
        # Also when another connection grants the restricted user IMPERSONATE.
        self.conn.query("GRANT IMPERSONATE ON alice TO chdb_restricted_local_filesystem")
        self.addCleanup(self.conn.query, "REVOKE IMPERSONATE ON alice FROM chdb_restricted_local_filesystem")
        for sql in ["EXECUTE AS alice SELECT 1", "EXECUTE AS default SELECT 1", "EXECUTE AS alice"]:
            with self.subTest(sql=sql):
                with self.assertRaisesRegex(Exception, f"{RESTRICTED}.*{DENIED}"):
                    restricted.query(sql)
        self.assertEqual(scalar(restricted, "SELECT currentUser()"), '"chdb_restricted_local_filesystem"')


class TestConnectionCredentials(_EngineWithTables):
    """The `user` and `password` connection options, with impersonation off."""

    def test_without_credentials_runs_as_default(self):
        self.assertEqual(scalar(self.connect(), WHO_COUNT), '"default",2')
        for options in ["&user=default", "&password=", "&user=default&password="]:
            with self.subTest(options=options):
                self.assertEqual(scalar(self.connect(options), WHO_COUNT), '"default",2')

    def test_logs_in_as_the_user(self):
        alice = self.connect("&user=alice&password=alice_password")
        self.assertEqual(scalar(alice, WHO), '"alice",2,1')
        with self.assertRaisesRegex(Exception, DENIED):
            alice.query("SELECT count() FROM u")
        with self.assertRaisesRegex(Exception, DENIED):
            alice.query("INSERT INTO t SELECT 3")
        with self.assertRaisesRegex(Exception, "SETTING_CONSTRAINT_VIOLATION"):
            alice.query("SET max_threads = 8")
        with self.assertRaisesRegex(Exception, "SUPPORT_IS_DISABLED"):
            alice.query("EXECUTE AS bob SELECT 1")
        self.assertEqual(scalar(self.connect("&user=bob"), WHO_COUNT), '"bob",2')
        self.assertEqual(scalar(self.conn, WHO_COUNT), '"default",2')

    def test_invalid_credentials_fail_the_connection(self):
        for options in ["&user=nobody", "&user=alice", "&user=alice&password=wrong", "&password=wrong", "&user="]:
            with self.subTest(options=options):
                with self.assertRaisesRegex(Exception, AUTH_FAILED):
                    self.connect(options)

    def test_connection_settings_keep_the_user_constraints(self):
        alice = self.connect("&user=alice&password=alice_password&max_threads=3")
        self.assertEqual(scalar(alice, "SELECT getSetting('max_threads')"), "3")
        with self.assertRaisesRegex(Exception, "SETTING_CONSTRAINT_VIOLATION"):
            self.connect("&user=alice&password=alice_password&max_threads=8")

    def test_restricted_connections_take_no_credentials(self):
        for options in ["&user=alice&password=alice_password", "&user=default", "&password="]:
            with self.subTest(options=options):
                with self.assertRaisesRegex(Exception, "Cannot combine restrict_local_filesystem_access"):
                    self.connect(options + "&restrict_local_filesystem_access=1")
        with self.assertRaisesRegex(Exception, "reserved for connections with restrict_local_filesystem_access=1"):
            self.connect("&user=chdb_restricted_local_filesystem")


class TestExecuteAsConfig(_EngineWithConfig):
    """Each subtest boots an engine with another config: no connection may stay open across them."""

    def check(self, config_body, enabled):
        self.write_config(config_body)
        conn = chdb.connect(f":memory:?config-file={self.config}")
        try:
            # Both report the flag in force, whichever key set it.
            sql = "SELECT value FROM system.server_settings WHERE name = 'allow_impersonate_user'"
            self.assertEqual(scalar(conn, sql), '"1"' if enabled else '"0"')
            self.assertEqual(scalar(conn, "SELECT getServerSetting('allow_impersonate_user')"), str(enabled).lower())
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

    def test_access_control_improvements_setting(self):
        self.check(improvements(1), enabled=True)
        self.check(improvements(0), enabled=False)

    def test_access_control_improvements_wins(self):
        self.check(top_level(1) + improvements(0), enabled=False)
        self.check(top_level(0) + improvements(1), enabled=True)


if __name__ == "__main__":
    unittest.main()
