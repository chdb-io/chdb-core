"""pytest plugin: deselect the chdb DataStore tests that need a ClickHouse server.

chdb's datastore/tests/conftest.py starts a ClickHouse server for the tests that
use its fixtures, with a bash script that downloads a Linux or macOS clickhouse
binary, and ClickHouse has no server for Windows. So on Windows, or wherever
CHDB_DATASTORE_SKIP_SERVER=1, chdb/test_chdb_datastore.sh loads this plugin
(-p datastore_skip_server) and those tests are deselected instead of failing in
setup.

A test needs the server when its fixture closure holds a server fixture. pytest
has already resolved that closure through fixtures that request other fixtures,
autouse fixtures and usefixtures marks, so tests that upstream adds are covered
as long as they reach the server through these fixtures. A renamed fixture does
not pass silently: its tests error out because the server cannot start.
"""

import pytest

SERVER_FIXTURES = frozenset({"clickhouse_server", "clickhouse_connection"})

_deselected = []


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(config, items):
    keep, dropped = [], []
    for item in items:
        needs_server = SERVER_FIXTURES.intersection(getattr(item, "fixturenames", ()))
        (dropped if needs_server else keep).append(item)
    if dropped:
        _deselected.extend(item.nodeid for item in dropped)
        config.hook.pytest_deselected(items=dropped)
        items[:] = keep


def pytest_terminal_summary(terminalreporter, exitstatus, config):
    terminalreporter.write_sep(
        "-", f"datastore_skip_server: deselected {len(_deselected)} test(s) that need a ClickHouse server"
    )
    if config.getoption("verbose") > 0:
        for nodeid in _deselected:
            terminalreporter.write_line(f"  {nodeid}")
