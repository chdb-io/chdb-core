# Running SQL as another user

A chDB connection runs its queries as the `default` user, as the user its `user` and `password` options log in as, or
as `chdb_restricted_local_filesystem` when it is opened with `restrict_local_filesystem_access=1`. To run a statement
under the grants, row policies and settings constraints of another user, define that user in a users file and run the
statement with `EXECUTE AS`. It is off unless the configuration enables it.

## Enabling it

`config.xml`:

```xml
<clickhouse>
    <users_config>/etc/myapp/users.xml</users_config>
    <access_control_improvements>
        <allow_impersonate_user>1</allow_impersonate_user>
    </access_control_improvements>
</clickhouse>
```

`users.xml`, with an `analyst` user that sees one table, only its own rows, and at most 4 threads:

```xml
<clickhouse>
    <profiles>
        <default/>
        <analyst>
            <max_threads>2</max_threads>
            <constraints><max_threads><max>4</max></max_threads></constraints>
        </analyst>
    </profiles>
    <quotas><default/></quotas>
    <users>
        <default>
            <password></password>
            <networks><ip>::/0</ip></networks>
            <profile>default</profile>
            <quota>default</quota>
            <access_management>1</access_management>
        </default>
        <analyst>
            <password>analyst_password</password>
            <networks><ip>::/0</ip></networks>
            <profile>analyst</profile>
            <quota>default</quota>
            <grants><query>GRANT SELECT ON default.events</query></grants>
            <databases><default><events><filter>tenant = 'acme'</filter></events></default></databases>
        </analyst>
    </users>
</clickhouse>
```

```python
import chdb

conn = chdb.connect("/var/lib/myapp/chdb?config-file=/etc/myapp/config.xml")
conn.query("EXECUTE AS analyst SELECT count() FROM events")
```

From C, pass `--config-file=/etc/myapp/config.xml` to `chdb_connect`.

## Rules

- The engine reads `access_control_improvements.allow_impersonate_user` when it starts, or the top-level
  `allow_impersonate_user` when the former is not set. Without either, or with `0`, `EXECUTE AS` fails with
  `SUPPORT_IS_DISABLED`.
- The connection's user needs `IMPERSONATE ON <user>`. A users file grants it with
  `<query>GRANT IMPERSONATE ON <user></query>`, or for every user with `<access_management>1</access_management>`.
  Without the grant `EXECUTE AS` fails with `ACCESS_DENIED`, and a target user that does not exist fails with
  `UNKNOWN_USER`.
- `EXECUTE AS <user> <statement>` runs only that statement as the user: the user's grants, row policies, settings
  profile and settings constraints apply. Settings the connection changed with `SET` apply too, clamped to the
  user's constraints. The next statement runs as the connection's user again, with its own settings, also after one
  that failed. `SET` inside it fails with `THERE_IS_NO_SESSION`; use a `SETTINGS` clause instead.
- `EXECUTE AS <user>` without a statement switches the connection to that user, with the user's settings profile and
  constraints, until it is closed. Other connections keep their users. Switching again needs `IMPERSONATE` granted to
  the new user, so a connection usually cannot switch back. Use the statement form when one connection serves
  several users.
- A connection opened with `restrict_local_filesystem_access=1` cannot run `EXECUTE AS` in either form, even if its
  user has been granted `IMPERSONATE`: it fails with `ACCESS_DENIED`.
- `query`, cursors, every output format (DataFrame and Arrow included) and query parameters work with `EXECUTE AS`.
  Streaming queries (`send_query`) accept only `SELECT`, and streaming inserts (`send_insert`) only `INSERT`, so both
  reject `EXECUTE AS`. Inline insert data (`EXECUTE AS u INSERT INTO t VALUES ...` or `... FORMAT CSV <data>`) is a
  `SYNTAX_ERROR`; use `INSERT INTO t SELECT ...`.
- The statement form runs outside the connection's session, so the connection's temporary tables, tables registered
  with `chdb_register_table` included, are not visible in it. The session form keeps them.
- `Python(df)` reads a Python object through a temporary table, so the user needs `CREATE TEMPORARY TABLE` for it.
- Tables in the `system` database need no `SELECT` grant: the embedded engine does not read
  `access_control_improvements.select_from_system_db_requires_grant`. Tables such as `system.users` still need their
  `SHOW` grants.

## Checking the setting

`SELECT value FROM system.server_settings WHERE name = 'allow_impersonate_user'` and
`SELECT getServerSetting('allow_impersonate_user')` return the flag `EXECUTE AS` checks, whichever key set it. The
`changed` and `default` columns describe only the top-level key, and libraries without this behavior report only the
top-level key as well.

## Logging in as a user

A connection logs in as a user from the users file with the `user` and `password` options:

```python
conn = chdb.connect("/var/lib/myapp/chdb?config-file=/etc/myapp/config.xml&user=analyst&password=analyst_password")
```

From C, pass `--user=analyst --password=analyst_password` to `chdb_connect`.

- Without either option the connection runs as `default`, with no login. With either one it logs in as `user`
  (`default` when only `password` is given), and an unknown user or a wrong password fails the connection with
  `AUTHENTICATION_FAILED` instead of falling back to `default`.
- The connection logs in from `127.0.0.1`, so the user's `networks` must allow it.
- Settings passed as connection options must satisfy the user's settings constraints, as with `SET`.
- `restrict_local_filesystem_access=1` cannot be combined with `user` or `password`, and the user name
  `chdb_restricted_local_filesystem` is reserved for those connections.
- Libraries without these options ignore them and run as `default`; `SELECT currentUser()` tells which user the
  connection got.

This is SQL-level authorization inside a host application you trust. It does not isolate SQL from the host process
and is not a sandbox for untrusted SQL.
