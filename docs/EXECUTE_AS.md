# Running SQL as another user

A chDB connection runs its queries as the `default` user, or as `chdb_restricted_local_filesystem` when it is opened
with `restrict_local_filesystem_access=1`. The `user` and `password` connection parameters do not log in as another
user. To run a statement under the grants, row policies and settings constraints of another user, define that user in
a users file and run the statement with `EXECUTE AS`. It is off unless the configuration enables it.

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
  user's constraints. The next statement runs as the connection's user again, also after one that failed. `SET`
  inside it fails with `THERE_IS_NO_SESSION`; use a `SETTINGS` clause instead.
- `EXECUTE AS <user>` without a statement switches the connection to that user until it is closed. Use the
  statement form when one connection serves several users.
- A connection opened with `restrict_local_filesystem_access=1` cannot impersonate anyone: its user has no
  `IMPERSONATE` grant.
- Streaming queries (`send_query`) accept only `SELECT`, so run `EXECUTE AS` with `query`.
- Tables in the `system` database need no `SELECT` grant: the embedded engine does not read
  `access_control_improvements.select_from_system_db_requires_grant`. Tables such as `system.users` still need their
  `SHOW` grants.

This is SQL-level authorization inside a host application you trust. It does not isolate SQL from the host process
and is not a sandbox for untrusted SQL.
