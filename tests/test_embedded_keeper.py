#!python3

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import unittest

import chdb

try:
    import psutil
except ImportError:
    psutil = None

# The embedded Keeper (chdb-io/chdb-core#356): `embedded_keeper=1` on a persistent
# path runs a single-node ClickHouse Keeper inside the engine, so KeeperMap tables
# work without an external ZooKeeper or Keeper.

KEEPER = "embedded_keeper=1"
NIL_UUID = "00000000-0000-0000-0000-000000000000"


def keeper_available():
    path = tempfile.mkdtemp(prefix="chdb_keeper_probe_")
    try:
        chdb.connect(f"{path}?{KEEPER}").close()
        return True
    except Exception as exc:
        if "not available" in str(exc):
            return False
        raise
    finally:
        shutil.rmtree(path, ignore_errors=True)


def listening_sockets(pid="self"):
    """The (address, port) pairs the process listens on over TCP: from /proc on Linux, from psutil on
    Windows."""
    if sys.platform == "win32":
        process = psutil.Process() if pid == "self" else psutil.Process(pid)
        connections = process.net_connections(kind="tcp") if hasattr(process, "net_connections") else process.connections(kind="tcp")
        return [tuple(c.laddr) for c in connections if c.status == psutil.CONN_LISTEN]

    inodes = set()
    fd_dir = f"/proc/{pid}/fd"
    for fd in os.listdir(fd_dir):
        try:
            target = os.readlink(os.path.join(fd_dir, fd))
        except OSError:
            continue
        if target.startswith("socket:["):
            inodes.add(target[len("socket:["):-1])

    result = []
    for name, family in (("tcp", socket.AF_INET), ("tcp6", socket.AF_INET6)):
        try:
            with open(f"/proc/{pid}/net/{name}") as f:
                lines = f.readlines()[1:]
        except OSError:
            continue
        for line in lines:
            fields = line.split()
            local, state, inode = fields[1], fields[3], fields[9]
            if state != "0A" or inode not in inodes:
                continue
            addr_hex, port_hex = local.split(":")
            raw = bytes.fromhex(addr_hex)
            # /proc prints the address as 32-bit words in host (little-endian) order.
            raw = b"".join(raw[i:i + 4][::-1] for i in range(0, len(raw), 4))
            result.append((socket.inet_ntop(family, raw), int(port_hex, 16)))
    return result


def thread_count():
    """The number of threads in this process: from /proc on Linux, from psutil on Windows."""
    if sys.platform == "win32":
        return psutil.Process().num_threads()
    return len(os.listdir("/proc/self/task"))


def scalar(conn, sql):
    return str(conn.query(sql, "TSV")).strip()


def run_child(code, *args, timeout=120):
    return subprocess.run(
        [sys.executable, "-c", code, *args],
        capture_output=True,
        text=True,
        timeout=timeout,
    )


CHILD_WRITER = """
import sys, chdb
# Snapshot every 100 log entries, so recovery reads a snapshot and replays the log after it.
conn = chdb.connect(sys.argv[1] + '?embedded_keeper=1&keeper_server.coordination_settings.snapshot_distance=100')
conn.query("CREATE TABLE IF NOT EXISTS claims (k String, v UInt64) ENGINE = KeeperMap('/claims') PRIMARY KEY k")
conn.query("SET keeper_map_strict_mode = 1")
i = 0
while True:
    conn.query(f"INSERT INTO claims VALUES ('k{i}', {i})")
    print(i, flush=True)
    i += 1
"""

CHILD_CONNECT = """
import sys, chdb
try:
    chdb.connect(sys.argv[1] + '?embedded_keeper=1').close()
except Exception as exc:
    print(exc)
    sys.exit(3)
"""

CHILD_SERVE = """
import sys, chdb
conn = chdb.connect(sys.argv[1] + '?embedded_keeper=1')
print(str(conn.query("SELECT port FROM system.zookeeper_connection", "TSV")).strip(), flush=True)
sys.stdin.read()
conn.close()
"""

CHILD_EXIT_WITH_OPEN_CONNECTION = """
import sys, chdb
conn = chdb.connect(sys.argv[1] + '?embedded_keeper=1')
conn.query("CREATE TABLE kv (k String, v String) ENGINE = KeeperMap('/exit') PRIMARY KEY k")
conn.query("INSERT INTO kv VALUES ('a', 'left open')")
"""


@unittest.skipUnless(
    sys.platform.startswith("linux") or (sys.platform == "win32" and psutil is not None),
    "lists the listening sockets and threads through /proc, or through psutil on Windows",
)
class TestEmbeddedKeeper(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not keeper_available():
            raise unittest.SkipTest("this build has no Keeper (NuRaft) support")

    def setUp(self):
        self.path = tempfile.mkdtemp(prefix="chdb_keeper_")

    def tearDown(self):
        shutil.rmtree(self.path, ignore_errors=True)

    def connect(self, options=KEEPER):
        return chdb.connect(f"{self.path}?{options}" if options else self.path)

    def test_default_startup_opens_no_listener(self):
        before = listening_sockets()
        conn = self.connect(options="")
        try:
            self.assertEqual(listening_sockets(), before)
            # The Keeper system tables exist only with a Keeper configured.
            self.assertEqual(
                scalar(
                    conn,
                    "SELECT count() FROM system.tables WHERE database = 'system' "
                    "AND (name LIKE 'zookeeper%' OR name LIKE 'keeper%')",
                ),
                "0",
            )
            with self.assertRaisesRegex(Exception, "keeper_map_path_prefix"):
                conn.query("CREATE TABLE kv (k String, v String) ENGINE = KeeperMap('/kv') PRIMARY KEY k")
        finally:
            conn.close()
        self.assertFalse(os.path.exists(os.path.join(self.path, "coordination")))

    def test_listens_only_on_loopback_and_stops_on_close(self):
        before = listening_sockets()
        conn = self.connect()
        try:
            opened = [s for s in listening_sockets() if s not in before]
            # The client listener and the Raft listener, both on ports picked by the kernel.
            self.assertEqual(len(opened), 2, opened)
            for address, port in opened:
                self.assertEqual(address, "127.0.0.1")
                self.assertNotEqual(port, 0)
            host, port = scalar(conn, "SELECT host, port FROM system.zookeeper_connection").split("\t")
            self.assertEqual(host, "127.0.0.1")
            self.assertIn(("127.0.0.1", int(port)), opened)
        finally:
            conn.close()
        self.assertEqual(listening_sockets(), before)

    def test_four_letter_words_are_refused(self):
        conn = self.connect()
        try:
            port = int(scalar(conn, "SELECT port FROM system.zookeeper_connection"))
            for command in (b"ruok", b"stat", b"mntr"):
                with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
                    sock.sendall(command)
                    self.assertEqual(sock.recv(1024), b"", command)
            # The listener keeps serving the engine.
            self.assertGreater(int(scalar(conn, "SELECT count() FROM system.zookeeper WHERE path = '/'")), 0)
        finally:
            conn.close()

    def test_layout_and_restart(self):
        conn = self.connect()
        try:
            conn.query("CREATE TABLE kv (k String, v String) ENGINE = KeeperMap('/kv') PRIMARY KEY k")
            conn.query("INSERT INTO kv VALUES ('a', 'one'), ('b', 'two')")
            conn.query("ALTER TABLE kv UPDATE v = 'three' WHERE k = 'b'")
        finally:
            conn.close()

        coordination = os.path.join(self.path, "coordination")
        self.assertTrue(os.path.isfile(os.path.join(coordination, "state")))
        self.assertTrue(any(name.startswith("changelog_") for name in os.listdir(os.path.join(coordination, "logs"))))
        # A clean close writes a snapshot.
        self.assertTrue(any(name.startswith("snapshot_") for name in os.listdir(os.path.join(coordination, "snapshots"))))

        conn = self.connect()
        try:
            # Ready on return: the first query after connecting sees the recovered state.
            self.assertEqual(scalar(conn, "SELECT is_leader FROM system.keeper_cluster"), "true")
            self.assertEqual(
                scalar(conn, "SELECT k, v, _version FROM kv ORDER BY k"),
                "a\tone\t0\nb\tthree\t1",
            )
        finally:
            conn.close()

    def test_nodes_named_after_server_uuid(self):
        conn = self.connect()
        try:
            server_uuid = scalar(conn, "SELECT serverUUID()")
            self.assertNotEqual(server_uuid, NIL_UUID)
            # Keeper already had the UUID when the engine opened its session.
            self.assertEqual(
                scalar(conn, "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/sessions/zookeeper'"),
                server_uuid,
            )
            conn.query("CREATE TABLE kv (k String, v String) ENGINE = KeeperMap('/named') PRIMARY KEY k")
            # The table's node: the table UUID followed by the server UUID.
            node = scalar(conn, "SELECT name FROM system.zookeeper WHERE path = '/keeper_map_tables/named/metadata/tables'")
            self.assertEqual(node[36:], server_uuid)
        finally:
            conn.close()

    def test_table_of_nil_server_uuid(self):
        # chDB before chdb-io/chdb-core#366 wrote no `uuid` file and ran with a nil one.
        uuid_file = os.path.join(self.path, "uuid")
        tables = "SELECT name FROM system.zookeeper WHERE path = '/keeper_map_tables/nil/metadata/tables'"
        with open(uuid_file, "w") as f:
            f.write(NIL_UUID)
        conn = self.connect()
        try:
            self.assertEqual(scalar(conn, "SELECT serverUUID()"), NIL_UUID)
            conn.query("CREATE TABLE kv (k String, v String) ENGINE = KeeperMap('/nil') PRIMARY KEY k")
            conn.query("INSERT INTO kv VALUES ('a', 'before')")
            node = scalar(conn, tables)
            self.assertEqual(node[36:], NIL_UUID)
            table_uuid = node[:36]
        finally:
            conn.close()
        os.remove(uuid_file)

        conn = self.connect()
        try:
            server_uuid = scalar(conn, "SELECT serverUUID()")
            self.assertNotEqual(server_uuid, NIL_UUID)
            conn.query("INSERT INTO kv VALUES ('b', 'after')")
            self.assertEqual(scalar(conn, "SELECT k, v FROM kv ORDER BY k"), "a\tbefore\nb\tafter")
            # The table's node now carries the new UUID, and no other is left.
            self.assertEqual(scalar(conn, tables), table_uuid + server_uuid)
            # The table was the only one on its path, so its data goes with it.
            conn.query("DROP TABLE kv SYNC")
            self.assertEqual(scalar(conn, "SELECT count() FROM system.zookeeper WHERE path = '/keeper_map_tables'"), "0")
        finally:
            conn.close()

    def test_duplicate_keys_rejected_in_strict_mode(self):
        conn = self.connect()
        try:
            conn.query("CREATE TABLE kv (k String, v String) ENGINE = KeeperMap('/dup') PRIMARY KEY k")
            conn.query("INSERT INTO kv VALUES ('a', 'first')")
            conn.query("SET keeper_map_strict_mode = 1")
            with self.assertRaisesRegex(Exception, "Node exists"):
                conn.query("INSERT INTO kv VALUES ('a', 'second')")
            # The batch is one multi request: the new key is not written either.
            with self.assertRaisesRegex(Exception, "Node exists"):
                conn.query("INSERT INTO kv VALUES ('b', 'new'), ('a', 'third')")
            self.assertEqual(scalar(conn, "SELECT k, v FROM kv ORDER BY k"), "a\tfirst")

            conn.query("SET keeper_map_strict_mode = 0")
            conn.query("INSERT INTO kv VALUES ('a', 'overwritten')")
            self.assertEqual(scalar(conn, "SELECT v FROM kv WHERE k = 'a'"), "overwritten")
        finally:
            conn.close()

    def test_concurrent_claims_have_one_winner(self):
        conn = self.connect()
        try:
            conn.query("CREATE TABLE claims (k String, owner UInt64) ENGINE = KeeperMap('/claims') PRIMARY KEY k")
            threads_count = 8
            barrier = threading.Barrier(threads_count)
            winners = []
            errors = []

            def claim(owner):
                try:
                    worker = self.connect()
                    worker.query("SET keeper_map_strict_mode = 1")
                    barrier.wait(timeout=60)
                except Exception as exc:
                    barrier.abort()
                    errors.append(exc)
                    return
                try:
                    for job in range(20):
                        try:
                            worker.query(f"INSERT INTO claims VALUES ('job{job}', {owner})")
                            winners.append((job, owner))
                        except Exception as exc:
                            if "Node exists" not in str(exc):
                                errors.append(exc)
                finally:
                    worker.close()

            threads = [threading.Thread(target=claim, args=(i,)) for i in range(threads_count)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            self.assertEqual(errors, [])
            self.assertEqual(sorted(job for job, _ in winners), list(range(20)))
            stored = scalar(conn, "SELECT k, owner FROM claims ORDER BY toUInt64(substring(k, 4))")
            self.assertEqual(stored, "\n".join(f"job{job}\t{owner}" for job, owner in sorted(winners)))
        finally:
            conn.close()

    def test_strict_updates_check_versions(self):
        conn = self.connect()
        try:
            conn.query("CREATE TABLE counter (k String, v UInt64) ENGINE = KeeperMap('/counter') PRIMARY KEY k")
            conn.query("INSERT INTO counter VALUES ('c', 0)")
            self.assertEqual(scalar(conn, "SELECT v, _version FROM counter"), "0\t0")

            threads_count = 8
            barrier = threading.Barrier(threads_count)
            applied = []
            errors = []

            def increment():
                try:
                    worker = self.connect()
                    worker.query("SET keeper_map_strict_mode = 1")
                    barrier.wait(timeout=60)
                except Exception as exc:
                    barrier.abort()
                    errors.append(exc)
                    return
                try:
                    for _ in range(10):
                        try:
                            worker.query("ALTER TABLE counter UPDATE v = v + 1 WHERE k = 'c'")
                            applied.append(1)
                        except Exception as exc:
                            # A read-modify-write that lost the race is rejected, not applied twice.
                            if "Bad version" not in str(exc):
                                errors.append(exc)
                finally:
                    worker.close()

            threads = [threading.Thread(target=increment) for _ in range(threads_count)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            self.assertEqual(errors, [])
            self.assertGreater(len(applied), 0)
            self.assertEqual(scalar(conn, "SELECT v, _version FROM counter"), f"{len(applied)}\t{len(applied)}")
        finally:
            conn.close()

    def kill_writer(self, rows):
        """Runs CHILD_WRITER until it acknowledged `rows` inserts, then kills it. Returns the last acknowledged."""
        child = subprocess.Popen(
            [sys.executable, "-c", CHILD_WRITER, self.path],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        acknowledged = -1
        try:
            for line in child.stdout:
                acknowledged = int(line)
                if acknowledged >= rows:
                    break
        finally:
            # SIGKILL on POSIX, TerminateProcess on Windows: no chance to clean up either way.
            child.kill()
            _, stderr = child.communicate(timeout=60)
        self.assertGreaterEqual(acknowledged, rows, stderr)
        return acknowledged

    def test_recovers_after_sigkill(self):
        acknowledged = self.kill_writer(300)
        snapshots = os.listdir(os.path.join(self.path, "coordination", "snapshots"))
        self.assertTrue(any(name.startswith("snapshot_") for name in snapshots), snapshots)

        # The killed process held the directory lock; the kernel released it.
        conn = self.connect()
        try:
            # Every acknowledged insert survived, and the ones after it that committed before the kill
            # left no gap: the log was replayed in order.
            count, last = map(int, scalar(conn, "SELECT count(), max(v) FROM claims").split("\t"))
            self.assertGreaterEqual(last, acknowledged)
            self.assertEqual(count, last + 1)
            conn.query(f"INSERT INTO claims VALUES ('after_restart', {acknowledged})")
            self.assertEqual(scalar(conn, "SELECT v FROM claims WHERE k = 'after_restart'"), str(acknowledged))
        finally:
            conn.close()

    def test_recovers_from_torn_log_tail(self):
        acknowledged = self.kill_writer(150)
        # A crash in the middle of a write leaves a partial record at the end of the latest log.
        logs_dir = os.path.join(self.path, "coordination", "logs")
        logs = [name for name in os.listdir(logs_dir) if name.startswith("changelog_")]
        latest = max(logs, key=lambda name: int(name.split("_")[1]))
        latest_path = os.path.join(logs_dir, latest)
        os.truncate(latest_path, os.path.getsize(latest_path) - 10)

        conn = self.connect()
        try:
            # The torn record is dropped, at most the last write, and the rest is intact.
            count, last = map(int, scalar(conn, "SELECT count(), max(v) FROM claims").split("\t"))
            self.assertGreaterEqual(last, acknowledged - 1)
            self.assertEqual(count, last + 1)
            conn.query(f"INSERT INTO claims VALUES ('after_restart', {acknowledged})")
        finally:
            conn.close()

        conn = self.connect()
        try:
            self.assertEqual(scalar(conn, "SELECT count() FROM claims"), str(count + 1))
        finally:
            conn.close()

    def test_external_keeper_config_still_works(self):
        # Another process's embedded Keeper stands in for an external Keeper.
        keeper_path = tempfile.mkdtemp(prefix="chdb_keeper_external_")
        server = subprocess.Popen(
            [sys.executable, "-c", CHILD_SERVE, keeper_path],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            port = int(server.stdout.readline() or 0)
            self.assertNotEqual(port, 0)
            before = listening_sockets()
            conn = self.connect(
                f"zookeeper.node.host=127.0.0.1&zookeeper.node.port={port}&keeper_map_path_prefix=/external"
            )
            try:
                self.assertEqual(listening_sockets(), before)
                conn.query("CREATE TABLE kv (k String, v String) ENGINE = KeeperMap('/kv') PRIMARY KEY k")
                conn.query("INSERT INTO kv VALUES ('a', 'remote')")
                self.assertEqual(scalar(conn, "SELECT v FROM kv"), "remote")
                self.assertEqual(scalar(conn, "SELECT port FROM system.zookeeper_connection"), str(port))
            finally:
                conn.close()
            self.assertFalse(os.path.exists(os.path.join(self.path, "coordination")))
        finally:
            _, stderr = server.communicate(input="", timeout=60)
            shutil.rmtree(keeper_path, ignore_errors=True)
        self.assertEqual(server.returncode, 0, stderr)

    def test_second_process_is_locked_out(self):
        conn = self.connect()
        try:
            conn.query("CREATE TABLE kv (k String, v String) ENGINE = KeeperMap('/lock') PRIMARY KEY k")
            child = run_child(CHILD_CONNECT, self.path)
            self.assertEqual(child.returncode, 3, child.stdout + child.stderr)
            self.assertIn("Cannot lock file", child.stdout)
            # The owner's Keeper is untouched.
            conn.query("INSERT INTO kv VALUES ('a', 'still mine')")
            self.assertEqual(scalar(conn, "SELECT v FROM kv"), "still mine")
        finally:
            conn.close()

    def test_exit_with_open_connection(self):
        child = run_child(CHILD_EXIT_WITH_OPEN_CONNECTION, self.path)
        self.assertEqual(child.returncode, 0, child.stderr)
        conn = self.connect()
        try:
            self.assertEqual(scalar(conn, "SELECT v FROM kv"), "left open")
        finally:
            conn.close()

    def test_repeated_open_close(self):
        before = listening_sockets()
        threads = []
        for i in range(6):
            conn = self.connect()
            try:
                if i == 0:
                    conn.query("CREATE TABLE kv (k String, v UInt64) ENGINE = KeeperMap('/cycle') PRIMARY KEY k")
                conn.query(f"INSERT INTO kv VALUES ('k{i}', {i})")
                self.assertEqual(scalar(conn, "SELECT count() FROM kv"), str(i + 1))
            finally:
                conn.close()
            self.assertEqual(listening_sockets(), before)
            threads.append(thread_count())
        # Idle pool threads may linger, but a Keeper's worth of threads per cycle would add up.
        self.assertLessEqual(threads[-1], threads[1] + 4, threads)

    def test_needs_persistent_path(self):
        with self.assertRaisesRegex(Exception, "persistent database path"):
            chdb.connect(f":memory:?{KEEPER}")
        conn = chdb.connect(":memory:")
        try:
            self.assertEqual(scalar(conn, "SELECT 1"), "1")
        finally:
            conn.close()

    def test_conflicting_keeper_config_rejected(self):
        with self.assertRaisesRegex(Exception, "cannot be combined with the <zookeeper>"):
            self.connect(f"{KEEPER}&zookeeper.node.host=localhost")
        with self.assertRaisesRegex(Exception, "cannot be combined with <keeper_server><tcp_port>"):
            self.connect(f"{KEEPER}&keeper_server.tcp_port=9181")
        conn = self.connect()
        conn.close()

    def test_start_failure_is_reported_and_cleaned_up(self):
        # Keeper cannot create its storage under a regular file.
        open(os.path.join(self.path, "coordination"), "w").close()
        before = listening_sockets()
        with self.assertRaisesRegex(Exception, "coordination"):
            self.connect()
        self.assertEqual(listening_sockets(), before)

        os.remove(os.path.join(self.path, "coordination"))
        conn = self.connect()
        try:
            conn.query("CREATE TABLE kv (k String, v String) ENGINE = KeeperMap('/retry') PRIMARY KEY k")
            conn.query("INSERT INTO kv VALUES ('a', 'b')")
            self.assertEqual(scalar(conn, "SELECT v FROM kv"), "b")
        finally:
            conn.close()

    def test_joining_connection_must_match(self):
        conn = self.connect()
        try:
            conn.query("CREATE TABLE kv (k String, v String) ENGINE = KeeperMap('/join') PRIMARY KEY k")
            conn.query("INSERT INTO kv VALUES ('a', 'shared')")
            with self.assertRaisesRegex(Exception, "embedded_keeper=false"):
                self.connect("embedded_keeper=0")
            # A connection that does not mention the option joins the running engine.
            other = self.connect(options="")
            try:
                self.assertEqual(scalar(other, "SELECT v FROM kv"), "shared")
            finally:
                other.close()
        finally:
            conn.close()

        # Tables of a KeeperMap directory need Keeper to load: reopening it without the option fails.
        with self.assertRaisesRegex(Exception, "keeper_map_path_prefix"):
            self.connect(options="")

        other_path = tempfile.mkdtemp(prefix="chdb_keeper_plain_")
        try:
            conn = chdb.connect(other_path)
            try:
                with self.assertRaisesRegex(Exception, "embedded_keeper=true"):
                    chdb.connect(f"{other_path}?{KEEPER}")
            finally:
                conn.close()
        finally:
            shutil.rmtree(other_path, ignore_errors=True)


def tree_state(path):
    """The name, size and modification time of every file under `path`."""
    state = []
    for root, _, names in os.walk(path):
        for name in names:
            file = os.path.join(root, name)
            st = os.stat(file)
            state.append((os.path.relpath(file, path), st.st_size, st.st_mtime_ns))
    return sorted(state)


class TestReopenWithoutEmbeddedKeeper(unittest.TestCase):
    """Startup only, so it runs on every platform."""

    @classmethod
    def setUpClass(cls):
        if not keeper_available():
            raise unittest.SkipTest("this build has no Keeper (NuRaft) support")

    def setUp(self):
        self.path = tempfile.mkdtemp(prefix="chdb_keeper_reopen_")
        self.coordination = os.path.join(self.path, "coordination")

    def tearDown(self):
        shutil.rmtree(self.path, ignore_errors=True)

    def create_keeper_map_table(self):
        conn = chdb.connect(f"{self.path}?{KEEPER}")
        try:
            conn.query("CREATE TABLE claims (k String, v String) ENGINE = KeeperMap('/reopen') PRIMARY KEY k")
            conn.query("INSERT INTO claims VALUES ('job', 'saved')")
        finally:
            conn.close()

    def assert_reopens_with_keeper(self):
        conn = chdb.connect(f"{self.path}?{KEEPER}")
        try:
            self.assertEqual(scalar(conn, "SELECT v FROM claims WHERE k = 'job'"), "saved")
        finally:
            conn.close()

    def test_error_suggests_the_option(self):
        self.create_keeper_map_table()
        before = tree_state(self.coordination)
        with self.assertRaises(Exception) as cm:
            chdb.connect(self.path)
        message = str(cm.exception)
        self.assertRegex(message, r"embedded Keeper in \S*coordination\. ")
        hint = "reopen it with embedded_keeper=1 (--embedded_keeper=1 as a chdb_connect argument). Waited job failed"
        self.assertIn(hint, message)
        self.assertNotIn("<zookeeper>", message)
        # The load error, its code and the table's error follow the hint.
        self.assertIn("(ASYNC_LOAD_WAIT_FAILED)", message)
        self.assertIn("KeeperMap is disabled because 'keeper_map_path_prefix' config is not defined", message)
        self.assertIn("(BAD_ARGUMENTS)", message)
        # No Keeper was started over the state, and the failed connect released the lock.
        self.assertEqual(tree_state(self.coordination), before)
        self.assert_reopens_with_keeper()

    def test_error_with_external_keeper_config(self):
        self.create_keeper_map_table()
        with self.assertRaises(Exception) as cm:
            chdb.connect(f"{self.path}?zookeeper.node.host=127.0.0.1&zookeeper.node.port=1")
        message = str(cm.exception)
        self.assertIn("'keeper_map_path_prefix' config is not defined", message)
        self.assertIn(
            "reopen it with embedded_keeper=1 (--embedded_keeper=1 as a chdb_connect argument) instead of the <zookeeper> "
            "configuration. To use the configured ZooKeeper or Keeper, set keeper_map_path_prefix. Waited job failed",
            message,
        )
        self.assert_reopens_with_keeper()

    def test_no_hint_without_keeper_state(self):
        self.create_keeper_map_table()
        moved = self.coordination + "_moved"
        os.rename(self.coordination, moved)
        try:
            with self.assertRaises(Exception) as cm:
                chdb.connect(self.path)
            message = str(cm.exception)
            self.assertIn("'keeper_map_path_prefix' config is not defined", message)
            self.assertNotIn("embedded_keeper=1", message)
        finally:
            os.rename(moved, self.coordination)
        self.assert_reopens_with_keeper()

    def test_keeper_state_without_keeper_map_tables_opens(self):
        conn = chdb.connect(f"{self.path}?{KEEPER}")
        try:
            conn.query("CREATE TABLE dropped (k String, v String) ENGINE = KeeperMap('/dropped') PRIMARY KEY k")
            conn.query("INSERT INTO dropped VALUES ('a', 'b')")
            conn.query("DROP TABLE dropped SYNC")
            conn.query("CREATE TABLE plain (x UInt32) ENGINE = MergeTree ORDER BY x")
            conn.query("INSERT INTO plain VALUES (7)")
        finally:
            conn.close()
        self.assertTrue(os.path.isdir(self.coordination))

        conn = chdb.connect(self.path)
        try:
            self.assertEqual(scalar(conn, "SELECT x FROM plain"), "7")
        finally:
            conn.close()
        self.assertTrue(os.path.isdir(self.coordination))


if __name__ == "__main__":
    unittest.main()
