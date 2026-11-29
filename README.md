# cellar_idb

A metadata database for [cellar](https://github.com/novusinc/cellar) (our fork of
`whuppi/cellar`), on [`idb_shim`](https://pub.dev/packages/idb_shim): one record per
stored object (its size, content type, times, use counts and the caller's own metadata)
in the browser's IndexedDB, or in SQLite through `idb_sqflite`. The **bytes stay in
files or in the browser's OPFS**, in a cellar `DataStore`; they never pass through the
database.

What it buys: *how many bytes does a partition hold* is the read of one row, and *which
objects go first* (oldest written, least recently used, least frequently used) is an index
scan, so cellar's lifecycle never lists a partition to answer either. Measured on 1,000,000
entries: 0.4 to 0.8 ms to find the next five to evict, and 0.8 to 1.0 ms to write a record
and its total.

## What is in it

| | |
|---|---|
| `IdbFileMetadataStore` | cellar's `FileMetadataStore` on `idb_shim`. `records` (key `[partition, key]`) with four indexes, each led by the partition: `lastModified`, `lastUsed`, `[accessCount, lastUsed]`, `size`; and `totals`, one row per partition, changed in the transaction of the record. |
| `ComposedBackend` | a cellar `StorageBackend` and `UsageSource` for **one partition**: the bytes go to a `DataStore` first and the record is the commit; a delete takes the record first. It passes cellar's conformance battery, and a `Cellar` with a cap on write evicts through it without listing. |
| `openSqliteMetadataStore` (`cellar_idb_sqlite.dart`) | opens the SQLite file **and always returns a usable store**, protecting what is in it (below). |
| `MetadataSnapshotter` | an hourly, atomic, gzipped copy of every record, from which a rebuild restores what the bytes do not say. |

## Why the protections

`idb_sqflite` 1.5.3 loses rows **without an error** in two ways, both reproduced by this
package's tests on a real file:

- a file whose internal version is newer than the package knows is **emptied** (its
  downgrade hook deletes the database), which a rollback or a second app on the file does;
- a file whose `__version` row is wrong has its bookkeeping tables **dropped and made again**.

So the SQLite file is looked at first, read only, and set aside whole (`.quarantined-<time>`,
the newest kept for 30 days) if `idb_sqflite` would damage it; it is opened through a
`GuardedDatabaseFactory`, which throws in place of deleting; it is copied aside before the
first open after a change of format (`.before-upgrade`, kept until three later launches and
seven days have passed); a consistency check follows every open; and a rebuild recreates the
records from the data store's listing and the latest snapshot. A kill (SIGKILL) in the middle
of a commit or of a rebuild leaves the database whole.

## Pins

`pubspec.yaml` pins `cellar` and `idb_sqflite` by git commit, both our forks. The fork of
`idb_sqflite` makes a range of a composite key one index seek on SQLite 3.15 and later
(upstream sorts the whole range: 0.4 ms per thousand entries, 1.3 s at 1,000,000);
[the write-up](https://github.com/novusinc/novus/blob/dev/github_issues/idb-sqflite-composite-range-query.md)
has the measurements. When the pin moves, `metadataFormat` moves with it (a test checks), and
`tool/make_fixture.dart` writes a fixture for the new one; `test/fixtures_test.dart` opens
every fixture with today's code.

## Tests

`make check`: format, analyze, the VM tests (idb_shim's memory engine, SQLite, the kill and
fixture tests) and the browser tests (real IndexedDB and OPFS in Chrome).

MIT. Copyright (c) 2026 Novus Inc.
