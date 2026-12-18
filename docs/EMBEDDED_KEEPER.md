# Embedded Keeper

[KeeperMap](https://clickhouse.com/docs/en/engines/table-engines/special/keeper-map) tables keep their rows in
ClickHouse Keeper. chDB can run a single-node Keeper inside the engine, so KeeperMap works without a ZooKeeper or
Keeper server. It is the production ClickHouse Keeper (NuRaft), with one voter, storing its state under the chDB
data directory. It is off unless you ask for it.

## Enabling it

```python
import chdb

conn = chdb.connect("/var/lib/myapp/chdb?embedded_keeper=1")
conn.query("CREATE TABLE IF NOT EXISTS leases (k String, owner String) ENGINE = KeeperMap('/leases') PRIMARY KEY k")
conn.query("INSERT INTO leases SETTINGS keeper_map_strict_mode = 1 VALUES ('job-1', 'worker-a')")
```

- Pass `embedded_keeper=1` in the connection string, `--embedded_keeper=1` (or a bare `--embedded_keeper`) as a
  `chdb_connect` argument, or `<embedded_keeper>1</embedded_keeper>` in `config.xml`.
- It needs a persistent path. `:memory:` and other temporary paths are refused.
- It applies to the whole engine and is decided by the connection that starts it, whose path keeps Keeper's state.
  Later connections may leave the option out, and KeeperMap tables of other paths opened while the engine runs use
  the same Keeper. A connection that passes a different value is refused while the engine runs.
- Once a directory has KeeperMap tables, open it with the option every time: without it those tables fail to load and
  `connect` raises, with an error that points to `coordination/` and suggests `embedded_keeper=1`. Nothing in
  `coordination/` changes, and a directory whose Keeper state has no KeeperMap tables still opens without the option.
- It cannot be combined with `<zookeeper>`, `<keeper>`, `<auxiliary_zookeepers>` or `<interserver_listen_host>`, nor
  with `<keeper_server>` settings other than `<keeper_server><coordination_settings>`. To use your own ZooKeeper or
  Keeper, configure `<zookeeper>` and leave `embedded_keeper` out.
- `keeper_map_path_prefix` defaults to `/keeper_map_tables`. Set it to use another root.
- Builds without NuRaft (chdb-core-lite, WebAssembly) refuse the option with `SUPPORT_IS_DISABLED`.

Without the option nothing changes: no Keeper is started, no port is opened, and KeeperMap fails with "KeeperMap is
disabled because 'keeper_map_path_prefix' config is not defined" unless you configure a Keeper yourself.

Use `keeper_map_strict_mode = 1` for claims and compare-and-set updates. In strict mode an `INSERT` of an existing
key fails with "Node exists" (the whole insert, it is one Keeper transaction), and `ALTER TABLE ... UPDATE` and
`DELETE` fail with "Bad version" when the row changed after they read it. The `_version` virtual column exposes each
row's version. Without strict mode, inserts overwrite existing keys.

## Data layout

```
<path>/
    status              lock file, held by the process that owns the directory
    uuid                the server UUID, serverUUID(), written on first open
    metadata/ ...       table definitions, as without Keeper
    coordination/
        logs/           Raft log (changelog_*.bin)
        snapshots/      Keeper state snapshots (snapshot_*.bin.zstd)
        state           Raft term and vote
```

KeeperMap rows live only in `coordination/`, the table definitions only in `metadata/`. Copy the whole directory, and
only while no process has it open.

## Startup and readiness

Connecting with the option, chDB:

1. takes the lock on `<path>/status`. A second process fails here with "Cannot lock file ... Another server instance
   in same directory is already running", before it touches `coordination/`. Then it reads the server UUID from
   `<path>/uuid`, which names the engine's Keeper session and each KeeperMap table's entry in Keeper;
2. starts Keeper over `<path>/coordination`, which loads the latest snapshot, replays the log after it, elects
   itself leader and commits what it replayed;
3. starts the Keeper listener and opens the engine's Keeper session through it, then sends one request;
4. loads the tables.

`connect` returns only after all of this, so the first KeeperMap query sees the recovered state. Without much log to
replay that takes about half a second, most of it the election. `system.keeper_cluster` shows the node as leader,
`system.zookeeper_connection` shows the engine's session, and `system.keeper_snapshots` and `system.keeper_changelogs`
list the files Keeper uses. These tables exist only while Keeper is configured. If any step fails,
for example because `coordination/` cannot be written or recovery does not finish within
`keeper_server.coordination_settings.startup_timeout` (180 s), `connect` raises, Keeper is stopped and the lock is
released. Recovery time grows with the log written since the last snapshot. A snapshot is written every
`snapshot_distance` (100000) log entries and on clean shutdown.

## Network

Keeper's client listener and its Raft listener bind to `127.0.0.1` on ports the kernel picks, so there is nothing to
configure and nothing to collide with. The Raft listener has no peers. The client port is in
`system.zookeeper_connection`. There is no HTTP control endpoint and no Prometheus endpoint, and four-letter-word
commands (`ruok`, `mntr`, ...) are refused. chDB never queries a cloud metadata service for Keeper's placement; the
availability zone is empty.

The client port has no authentication. Other processes on the same host can connect to it and read or change
KeeperMap data, so the trust boundary is the host: don't rely on it to keep KeeperMap data from other local users.

## Durability

Keeper acknowledges a write after the Raft log entry holding it is written and `fsync`ed
(`keeper_server.coordination_settings.force_sync`, on by default).

- **Process crash** (`SIGKILL`, abort, OOM kill): every acknowledged write is in the log and is replayed on the next
  connect. A write in flight at the crash is either fully applied or absent.
- **Power loss or OS crash**: the same holds on Linux, provided the storage honours flushes. On macOS `fsync` does not
  flush the drive's write cache (that needs `F_FULLFSYNC`, which Keeper does not issue), so the most recent
  acknowledged writes can be lost.
- Setting `force_sync` to `false` keeps writes in the page cache: they still survive a process crash, but not a
  power loss.
- A damaged end of the latest log, such as a record cut short, is dropped on recovery: Keeper keeps the entries before
  it and continues in a new log file. Damage elsewhere, or a lost `coordination/` directory, is not repaired.

## Shutdown

Closing the last connection, `chdb_close_conn` on it, or interpreter exit with connections still open shuts the
tables and the engine's Keeper session down first, then stops the listener, closes the client connections, stops
Raft (writing a snapshot), joins Keeper's threads and releases the directory lock. A later `connect` in the same
process starts a new Keeper over the same directory.

## Tuning

`<keeper_server><coordination_settings>` is passed through, for example
`?embedded_keeper=1&keeper_server.coordination_settings.snapshot_distance=10000`. See the
[Keeper settings](https://clickhouse.com/docs/en/guides/sre/keeper/clickhouse-keeper#configuration).

The one difference from the server's defaults: unless any of `heart_beat_interval_ms`,
`election_timeout_lower_bound_ms` and `election_timeout_upper_bound_ms` is set, they are 100, 200 and 400 ms instead
of 500, 1000 and 2000. A single voter only waits for an election when it starts, so this only shortens `connect`.
