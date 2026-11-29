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
| `IdbFileMetadataStore` | cellar's `FileMetadataStore` on `idb_shim`, and the **journal** of the file operations the records imply. `records` (key `[partition, key]`) with four indexes, each led by the partition: `lastModified`, `lastUsed`, `[accessCount, lastUsed]`, `size`; `totals`, one row per partition, changed in the transaction of the record; and `operations`, the notes of file operations that are owed, nearly always empty. |
| `ComposedBackend` | a cellar `StorageBackend` and `UsageSource` for **one partition**. Bytes are staged in a `DataStore`, one transaction writes the record and a note, and the file is brought into line with the record. It passes cellar's conformance battery, and a `Cellar` with a cap on write evicts through it without listing the partition. |
| `openSqliteMetadataStore` (`cellar_idb_sqlite.dart`) | opens the SQLite file **and always returns a usable store**, protecting what is in it (below). |
| `MetadataSnapshotter` | an hourly, atomic, gzipped copy of every record, from which a rebuild restores what the bytes do not say. |

## How a file and its record stay in step

A file write and a database commit cannot be one atomic step. Comparing a listing of the files
with the records afterwards (a "rebuild") cannot fix that: the listing is older than the
comparison, so a write or a delete that lands between them is misjudged, and at 500,000 entries
it takes two minutes during which the cache cannot be used. So the database, which is
transactional, is also the **journal** of what the files owe it:

1. New bytes are **staged** (`DataStore.stage`): in the store, at no key, in no listing.
2. **One transaction** writes the record, the partition's total and a note that the key's file
   is owed. A delete removes the record and writes the same note.
3. The file is brought into line with the record **as it is now** (the staged bytes are renamed
   over the key, or the file is deleted), and the note is cleared.

A process killed after step 2 leaves the note, and `ComposedBackend.open` finishes it before the
backend is used; one killed before step 2 leaves staged bytes that no record names, which `open`
discards. So once `open` has returned, every record has its file and every file has its record,
whatever killed the last process, and nothing lists the partition to find out. A note names a
place and not an action ("make the file at this key match its record"), so doing one twice, or
late, after later changes, undoes nothing. Operations of one backend run one at a time, in the
order asked for, and a read of a key waits for the operation owed for it.

Measured on SQLite and files (macOS): a write 2.4 ms, against 2.0 ms for a write and a record
without the journal; a read 0.16 ms; an open with nothing owed 2.5 ms, with 100 operations owed
38 ms (the work is what was interrupted, not the size of the cache).

What the journal cannot know about is the world outside the cache: a file the OS removed, and a
database that was lost. A read that finds no file drops the record (`onLost`); the timed pass
(`reconcile`) looks at the oldest sixteen records and, if one is gone, rebuilds; and **`rebuild`**,
which recreates records from a listing of the files and the latest snapshot, is for a new or
replaced database only. It works in pages, each its own transaction, so the cache stays usable
while it runs: a lookup made during a rebuild of 100,000 entries waits 0.1 s, where it waited 21 s
in one transaction.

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
of a commit, of a rebuild, or of file operations (six kills of a process doing concurrent
writes, overwrites and deletes) leaves the database whole and the files in step with it.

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
