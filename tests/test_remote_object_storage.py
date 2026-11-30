#!python3
"""Object storage round trips: S3 against a local S3 server, Azure Blob Storage against Azurite.

Skipped unless CHDB_S3_TEST=1 (MinIO or moto, as in test_streaming_insert_s3.py) or
CHDB_AZURE_TEST=1 (Azurite's blob service; CHDB_AZURE_CONNECTION_STRING overrides its
well-known development account). Covers keys under a prefix, globs over them, and
BACKUP/RESTORE, whose paths inside the backup are built from the key the user gives.
"""

import os
import shutil
import tempfile
import unittest
import urllib.error
import urllib.request
import uuid

import chdb


S3_ENDPOINT = os.environ.get("CHDB_S3_ENDPOINT", "http://localhost:11111/test")
S3_ACCESS_KEY = os.environ.get("CHDB_S3_ACCESS_KEY", "clickhouse")
S3_SECRET_KEY = os.environ.get("CHDB_S3_SECRET_KEY", "clickhouse")

AZURE_CONNECTION_STRING = os.environ.get(
    "CHDB_AZURE_CONNECTION_STRING",
    "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
    "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
    "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;",
)
AZURE_CONTAINER = "chdbtest"


def _reachable(url):
    try:
        urllib.request.urlopen(url, timeout=3)
        return True
    except urllib.error.HTTPError:
        return True  # the server answered (403, 404, ...)
    except Exception:
        return False


def _s3_available():
    return os.environ.get("CHDB_S3_TEST") == "1" and _reachable(S3_ENDPOINT.rsplit("/", 1)[0])


def _azure_available():
    if os.environ.get("CHDB_AZURE_TEST") != "1":
        return False
    fields = dict(p.split("=", 1) for p in AZURE_CONNECTION_STRING.split(";") if "=" in p)
    return _reachable(fields.get("BlobEndpoint", ""))


class _ObjectStorageCase:
    """The same checks for both services; subclasses say how to address an object."""

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.conn = chdb.connect(self.dir)
        self.prefix = f"chdb_{uuid.uuid4().hex}"

    def tearDown(self):
        self.conn.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def table_function(self, key, structure="a UInt64, b String"):
        raise NotImplementedError

    def backup_destination(self, key):
        raise NotImplementedError

    def test_keys_under_a_prefix(self):
        for part in range(3):
            self.conn.query(
                f"INSERT INTO FUNCTION {self.table_function(f'{self.prefix}/dir/part_{part}.csv')} "
                f"SELECT number + {part * 10}, toString(number) FROM numbers(10)"
            )
        out = self.conn.query(
            f"SELECT count(), sum(a), uniqExact(_file) FROM {self.table_function(f'{self.prefix}/dir/*.csv')}",
            "CSV",
        ).data()
        self.assertEqual(out, "30,435,3\n")
        out = self.conn.query(
            f"SELECT _path FROM {self.table_function(f'{self.prefix}/dir/part_1.csv')} LIMIT 1", "CSV"
        ).data()
        self.assertTrue(out.strip().strip('"').endswith(f"{self.prefix}/dir/part_1.csv"), out)

    def test_backup_restore(self):
        self.conn.query("CREATE TABLE src (a UInt64, b String) ENGINE = MergeTree ORDER BY a")
        self.conn.query("INSERT INTO src SELECT number, toString(number) FROM numbers(1000)")
        destination = self.backup_destination(f"{self.prefix}/backup")
        self.conn.query(f"BACKUP TABLE src TO {destination}")
        self.conn.query(f"RESTORE TABLE src AS restored FROM {destination}")
        out = self.conn.query("SELECT count(), sum(a), max(b) FROM restored", "CSV").data()
        self.assertEqual(out, '1000,499500,"999"\n')


@unittest.skipUnless(_s3_available(), "set CHDB_S3_TEST=1 and run MinIO to enable S3 tests")
class TestS3(_ObjectStorageCase, unittest.TestCase):
    def table_function(self, key, structure="a UInt64, b String"):
        return f"s3('{S3_ENDPOINT}/{key}', '{S3_ACCESS_KEY}', '{S3_SECRET_KEY}', 'CSV', '{structure}')"

    def backup_destination(self, key):
        return f"S3('{S3_ENDPOINT}/{key}', '{S3_ACCESS_KEY}', '{S3_SECRET_KEY}')"


@unittest.skipUnless(_azure_available(), "set CHDB_AZURE_TEST=1 and run Azurite to enable Azure tests")
class TestAzureBlobStorage(_ObjectStorageCase, unittest.TestCase):
    def table_function(self, key, structure="a UInt64, b String"):
        return (
            f"azureBlobStorage('{AZURE_CONNECTION_STRING}', '{AZURE_CONTAINER}', '{key}', 'CSV', "
            f"'auto', '{structure}')"
        )

    def backup_destination(self, key):
        return f"AzureBlobStorage('{AZURE_CONNECTION_STRING}', '{AZURE_CONTAINER}', '{key}')"


if __name__ == "__main__":
    unittest.main()
