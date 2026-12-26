<!-- Guide to asking the database of a node with SQL through aruna-doctor. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Look into the database of a node

When something goes wrong, you can ask the database of a node yourself, with SQL. This page shows
how, with questions that come up when you run or debug a node.

A node keeps its state in `DATABASE_DIR`, in Fjall or in SQLite. In both, each row is a key and an
encoded value. An SQL tool that opens the SQLite file directly therefore sees the tables, but only
bytes in them. `aruna-doctor sql` decodes the rows and gives you tables with columns. It works in
the same way for Fjall and for SQLite, reads only, and never shows a key, token, password or secret.

- [Ask a stopped node](#ask-a-stopped-node)
- [Ask a node that keeps running](#ask-a-node-that-keeps-running)
- [Find your way around](#find-your-way-around)
- [Questions from practice](#questions-from-practice)
- [Tables and columns](#tables-and-columns)
- [What you cannot see](#what-you-cannot-see)
- [Export the tables](#export-the-tables)
- [Look at single rows without SQL](#look-at-single-rows-without-sql)
- [Export the raw rows](#export-the-raw-rows)

## Ask a stopped node

Stop the node, ask, and start it again:

```bash
cd /srv/aruna
docker compose stop aruna
docker compose run --rm --no-deps aruna /run/aruna-doctor sql /data "SELECT * FROM queues"
docker compose start aruna
```

`/data` is the `DATABASE_DIR` of the node. The command refuses a database that a running node uses.
Opening a database after a crash finishes the recovery, as a start of the node does. To keep the
files exactly as they are, copy the folder first and ask the copy.

A database of another [storage layout](deployment.md#storage-layout-number) needs the `aruna-doctor`
of the release that wrote it.

## Ask a node that keeps running

Take a backup, which the node allows while it serves, restore it into a new folder and ask that
folder. The backup shows the node as it was at that moment.

```bash
aruna-doctor backup /data /backups/node.backup
aruna-doctor restore /backups/node.backup /backups/look
aruna-doctor sql /backups/look "SELECT * FROM queues"
```

[Live database backups](deployment.md#live-database-backups-no-downtime) shows how to run the first
command in the container. Never start a node on the restored folder while the original one runs, and
delete the backup and the folder when you are done: they hold the secrets of the node.

## Find your way around

Without a query the command reads one query per line and knows these words:

| Word | Answer |
| --- | --- |
| `.tables` | the views and all tables that hold rows, with their columns |
| `.columns <table>` | the columns of one table |
| `.help` | the other words |

`SELECT * FROM tables` lists all tables, also the empty ones.

The queries are those of [SQLite](https://www.sqlite.org/lang_select.html), also when the node uses
Fjall. The text table cuts long cells. `--format json` and `--format csv` print every cell whole:

```bash
aruna-doctor sql --format csv /data "SELECT path, public FROM metadata_index"
```

```text
path,public
fields/north-meadow,1
fields/south-meadow,1
fields/old-orchard,0
```

## Questions from practice

**Which dataset has this path, and to which group does it belong?** Use `m.document_id = '...'` to
ask by id.

```text
SELECT m.document_id, g.name AS group_name, m.public, m.holders, m.updated_at
FROM metadata_index m JOIN groups g USING (group_id) WHERE m.path = 'fields/north-meadow'

document_id                | group_name | public | holders | updated_at
---------------------------+------------+--------+---------+-------------------------
01MAT7VH5M00010CGEBDFR0000 | Soil lab   | 1      | 3       | 2026-12-26T22:34:39.074Z
(1 row)
```

**Which datasets does a group have, and who can see them?**

```text
SELECT m.path, m.public, m.updated_at FROM metadata_index m JOIN groups g USING (group_id)
WHERE g.name = 'Soil lab' ORDER BY m.path

path                | public | updated_at
--------------------+--------+-------------------------
fields/north-meadow | 1      | 2026-12-26T22:34:39.074Z
fields/old-orchard  | 0      | 2026-12-26T22:34:31.800Z
fields/south-meadow | 1      | 2026-12-26T22:34:31.326Z
(3 rows)
```

**Which roles does a group have, and how many members does each have?**

```text
SELECT role.value ->> '$.name' AS role, json_array_length(role.value, '$.assigned_users') AS members
FROM groups g JOIN auth a ON a.key = g.group_id, json_each(a.value, '$.roles') role
WHERE g.name = 'Soil lab' ORDER BY role

role   | members
-------+--------
admin  | 1
user   | 0
viewer | 0
(3 rows)
```

**How much does each bucket hold?**

```text
SELECT bucket, COUNT(*) AS objects, SUM(size) AS bytes FROM objects GROUP BY bucket ORDER BY bytes DESC

bucket     | objects | bytes
-----------+---------+-------
lab-photos | 6       | 840000
soil-cores | 23      | 265216
(2 rows)
```

**Where does a file lie, and which versions does it have?** A row without a size marks a deletion.

```text
SELECT object_key, size, backend, path FROM object_versions
WHERE bucket = 'soil-cores' AND object_key = '2026/003.txt'

object_key   | size | backend      | path
-------------+------+--------------+---------------------------------------------------
2026/003.txt | 3584 | node:default | soil-cores/2026/003.txt_01MAT7VVKD2NA2V02ENGH1CDTB
2026/003.txt |      |              |
(2 rows)
```

**Which work is waiting?** An empty answer is a good one. A queue that never gets shorter tells you
where to look next; the table of the same name holds its rows.

```text
SELECT * FROM queues WHERE waiting > 0

queue                 | waiting
----------------------+--------
blob_pending_cleanups | 30
(1 row)
```

**Which changes from other nodes were refused?** They wait in quarantine with the reason. Without a
refused change the table is empty:

```text
SELECT reason, quarantined_at, acknowledged FROM sync_quarantine

reason | quarantined_at | acknowledged
-------+----------------+-------------
(0 rows)
```

**Which jobs did not succeed, and why?**

```text
SELECT kind, state, attempts, created_at, error FROM jobs
WHERE state <> 'succeeded' ORDER BY created_at DESC LIMIT 20

kind | state | attempts | created_at | error
-----+-------+----------+------------+------
(0 rows)
```

**How large is a table?** `value_bytes` holds the size of each value. Table names with a slash need
quotes.

```text
SELECT COUNT(*) AS rows, SUM(value_bytes) AS bytes FROM "sync/records"

rows  | bytes
------+--------
14671 | 2692983
(1 row)
```

## Tables and columns

Every keyspace is one table. The tables behind common questions have plain columns: users, groups,
buckets, objects, versions, stored copies, open uploads, metadata documents, jobs, the realm
configuration, node information and the work queues. Three views join them:

| View | Rows |
| --- | --- |
| `objects` | The current objects with size, hash and backend. |
| `object_versions` | Every version, also delete markers, with the path of its stored copy. |
| `queues` | Each work queue and how many rows wait in it. |

Every table also has these columns. `SELECT *` leaves out most of them; name them to read them.

| Column | Content |
| --- | --- |
| `key`, `key_hex` | The key in readable form, and its bytes. |
| `value`, `value_type` | The decoded row as JSON and its type. Read a field with `value ->> '$.name'`. |
| `status`, `problem` | `decoded`, `empty`, `not decoded` (no decoder in this release) or `unreadable`, with the reason. |
| `value_bytes`, `value_hex` | The size of the stored value, and its bytes where the table holds no secret. |

These filters with `=` read only the matching part of a large table: `bucket`, also together with
`object_key`, in `s3_buckets`, `blob_heads`, `blob_versions` and the two object views; the id in
`users`, `groups` and `jobs`; `key_hex` in every table, and `key` in most. Other filters can read the
whole table, row by row, without holding it in memory.

The text of metadata documents is in the table `"graph/terms"`. The graph of a small document is one
row in `"graph/graph_rows"`; the graph of a larger one is in `"graph/quads"` and `"graph/graphs"`.
Their names need the quotes.

## What you cannot see

Keys, tokens, passwords and sealed secrets never appear. A hidden field reads `[hidden]`, and
`value_hex` stays empty in every table that may hold a secret; `SELECT * FROM tables` gives the
reason for each. Names, email addresses, object keys and the text of metadata documents do appear.

For some tables this release has no decoder. Their `status` reads `not decoded`, and you see only the
key and the size. Among them are the event log of the datasets
(`metadata_event_log`), the history that the nodes exchange (`sync/records`) and the state of the
shards (`shard_manifest`, `shard_verification`).

## Export the tables

`aruna-doctor sql-export` writes the same tables to a file:

```bash
docker compose run --rm --no-deps -v /srv/aruna/backups:/backups aruna \
  /run/aruna-doctor sql-export /data /backups/node.sql
docker compose run --rm --no-deps -v /srv/aruna/backups:/backups aruna \
  /run/aruna-doctor sql-export /data /backups/objects.sqlite --table objects --table users
```

A name that ends in `.sql` gives a script that both SQLite (`sqlite3 node.db < node.sql`) and
PostgreSQL (`psql -f node.sql`) read. A name that ends in `.db`, `.sqlite` or `.sqlite3` gives an
SQLite database. `--table` limits the export and can be repeated; a view brings the tables it reads.
The command replaces an existing file only with `--overwrite`. The file is a copy to look at: a node
cannot start from it.

## Look at single rows without SQL

`aruna-doctor explore` prints rows as JSON:

```bash
docker compose run --rm --no-deps aruna /run/aruna-doctor explore keyspaces /data
docker compose run --rm --no-deps aruna /run/aruna-doctor explore entries /data <keyspace>
```

`explore keyspaces` lists the keyspaces, and `explore entries` prints the rows of one of them, with the
secrets they hold, so keep the output private. Only the private keys of the node and of the realm and
the ticket of a join show as `[hidden]`; `node-state --database-path /data --show-secrets` prints them.
`explore locations /data --backends-path /etc/aruna/backends.toml` lists stored files whose
backend is no longer configured. `report --database-path /data` prints a node report, and
`reclaim status /data` shows the pending deletes of each backend.

## Export the raw rows

`aruna-doctor export-raw` writes one database of a stopped node to a new file that other programs
read. It is the raw content: keys and values are the binary records of the node, not columns.

> [!CAUTION]
> The file holds every secret of the node, such as its private key and stored credentials. On Unix
> only its owner can read it. Keep it as safe as `DATABASE_DIR`, and delete it when you are done.

```bash
docker compose run --rm --no-deps -v /srv/aruna/backups:/backups aruna \
  /run/aruna-doctor export-raw /data /backups/node.sqlite
docker compose run --rm --no-deps -v /srv/aruna/backups:/backups aruna \
  /run/aruna-doctor export-raw /data /backups/graph.jsonl --format json-lines \
  --keyspace graph/graph_rows --keyspace graph/graphs --keyspace graph/quads \
  --keyspace graph/terms
```

The default format is one SQLite file with a table for each keyspace. Its table `keyspaces` tells
which table belongs to which keyspace. `--format json-lines` writes one JSON object for each row
with the key and value in hex, and as text where they are text. `--keyspace <name>` limits the
export and can be repeated. The keyspaces of the metadata graphs begin with `graph/`, those of
document sync with `sync/`. The command never replaces a file, and it refuses a database that a
running node uses.
