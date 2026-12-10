#!python3

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

import chdb

# serverUUID() of the embedded engine (chdb-io/chdb-core#366): as in the server, a persistent path keeps its own
# in `<path>/uuid`, written on first open. A temporary path gets a new one every time the engine starts.

NIL = "00000000-0000-0000-0000-000000000000"

CHILD = """
import sys, chdb
conn = chdb.connect(sys.argv[1])
print(str(conn.query("SELECT serverUUID()", "TSV")).strip())
conn.close()
"""


def server_uuid(path):
    conn = chdb.connect(path)
    try:
        return str(conn.query("SELECT serverUUID()", "TSV")).strip()
    finally:
        conn.close()


class TestServerUUID(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="chdb_server_uuid_")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_persistent_path(self):
        path = os.path.join(self.root, "db")
        first = server_uuid(path)
        self.assertNotEqual(first, NIL)
        with open(os.path.join(path, "uuid")) as f:
            self.assertEqual(f.read(), first)

        self.assertEqual(server_uuid(path), first)

        child = subprocess.run([sys.executable, "-c", CHILD, path], capture_output=True, text=True, timeout=120)
        self.assertEqual(child.returncode, 0, child.stderr)
        self.assertEqual(child.stdout.strip(), first)

    def test_paths_have_their_own(self):
        a = os.path.join(self.root, "a")
        b = os.path.join(self.root, "b")
        uuid_a = server_uuid(a)
        uuid_b = server_uuid(b)
        self.assertNotIn(NIL, (uuid_a, uuid_b))
        self.assertNotEqual(uuid_a, uuid_b)
        # The engine restarted in this process does not keep the previous path's.
        self.assertEqual(server_uuid(a), uuid_a)
        self.assertNotIn(server_uuid(":memory:"), (NIL, uuid_a, uuid_b))
        self.assertEqual(server_uuid(b), uuid_b)

    def test_temporary_path(self):
        first = server_uuid(":memory:")
        second = server_uuid(":memory:")
        self.assertNotIn(NIL, (first, second))
        self.assertNotEqual(first, second)

    def test_unreadable_file_is_replaced(self):
        path = os.path.join(self.root, "db")
        os.makedirs(path)
        with open(os.path.join(path, "uuid"), "w") as f:
            f.write("not a uuid")
        uuid = server_uuid(path)
        self.assertNotEqual(uuid, NIL)
        self.assertEqual(server_uuid(path), uuid)


if __name__ == "__main__":
    unittest.main()
