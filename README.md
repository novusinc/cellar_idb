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
| `IdbFileMetadataStore` | cellar's `FileMetadataStore` on `idb_shim`, and the **journal** of the file operations the records imply. `records` (key `[partition, key]`) with five indexes, each led by the partition: `lastModified`, `lastUsed`, `[accessCount, lastUsed]`, `size` and the digest in the metadata (`md5`, which `ComposedBackend.withMd5` looks up); `totals`, one row per partition, changed in the transaction of the record; and `operations`, the notes of file operations that are owed, nearly always empty. |
| `ComposedBackend` | a cellar `StorageBackend` and `UsageSource` for **one partition**. Bytes are staged in a `DataStore`, one transaction writes the record and a note, and the file is made to match the record. It passes cellar's conformance battery, and a `Cellar` with a cap on write evicts through it without listing the partition. |
| `openSqliteMetadataStore` (`cellar_idb_sqlite.dart`) | opens the SQLite file **and always returns a usable store**, protecting what is in it (below). |
| `MetadataSnapshotter` | an hourly, atomic, gzipped copy of every record, from which a repair restores what the bytes do not say. |

## How a file and its record stay in sync

**The full design, with diagrams, measurements and the questions a reviewer asks, is in
[docs/DESIGN.md](docs/DESIGN.md).** In short:

![A write stages its bytes, commits a record and a note in one transaction, then renames the bytes into place; a kill at any point is finished by the next open](docs/images/a-write-and-a-kill.svg)

A file write and a database commit cannot be one atomic step, and comparing a listing of the
files with the records afterwards cannot be exact (the listing is older than the comparison)
and, measured, blocked the cache for two minutes at 500,000 entries. So the database, which
is transactional, is also the **journal** of what the files owe it:

1. New bytes are **staged** (`DataStore.stage`): in the store, at no key, in no listing.
2. **One transaction** writes the record, the partition's total and a note that the key's file
   is owed. A delete removes the record and writes the same note.
3. The file is made to match the record **as it is now** (the staged bytes are renamed
   over the key, or the file is deleted), and the note is cleared.

A process killed after step 2 leaves the note, and `ComposedBackend.open` finishes it before the
backend is used; one killed before step 2 leaves staged bytes that no record names, which `open`
discards. Once `open` has returned, every record has its file and every file has its record,
and nothing lists the partition to find out (the sweep at each open lists it, to find
what the outside world changed). A note names a place and not an action, so doing
one twice, or late, undoes nothing.

**A repair** compares a partition's files with its records, key by key, and changes only
what differs. It runs whole, in the background, for a database that was lost or failed its
check, or whose files were purged from outside; and as routine, a **sweep** of the whole
partition at every open, in the background (and at a timed pass a day after the last), so
files removed or added from outside here and there are found. It reads the files in key
order a folder at a time (`DataStore.listInOrder`), in pages a lookup waits about a
hundredth of a second for; it writes down how far it got so that an application closed in
the middle goes on from there; one runner at a time holds a `RepairLock` that the platform
releases when its holder goes (`navigator.locks` in a browser, a file lock across desktop
processes); and a lookup that arrives during a repair after a loss finds the file and
makes its record at once. While it is pending the database notes every key the cache
changes, and the repair leaves those alone, so a listing older than a change is never
trusted and no clock decides anything ([docs/DESIGN.md](docs/DESIGN.md), section 6).

**A checksum in each record.** A write sums its bytes (CRC-32) as they are staged, and a
whole read is checked against the sum, at an object's first whole read of a session (or at
every one, with `checkEveryRead`): bytes torn by a power cut, or changed from outside to
other bytes of the same size, throw `CorruptedFileError`, and the object goes.

**Writes in groups.** Record writes and removals that arrive while one is being committed
go together in the next transaction (group commit), so a burst of writes shares the cost
of a commit; one alone waits for nothing.

Measured on SQLite and files (macOS, the folders flushed with Apple's barrier): a write of
1 KB 6 to 8 ms, and a burst of 50 of them begun together all acknowledged by 51 to 53 ms
(230 to 253 ms without group commit, and without the settles of a burst grouped); a write
begun 20 ms into such a burst 29 to 31 ms; 15 calls to SQLite a write, 9.3 in a burst; a read 0.1 to 0.2 ms; an open with
nothing owed 2.5 ms; a repair of 100,000 files 28 s in the background, during which a lookup
waits 13 ms.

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
seven days have passed); a consistency check follows every open; and a repair recreates the
records from the data store's listing and the latest snapshot. A kill (SIGKILL) in the middle
of a commit, of a repair, or of file operations (six kills of a process doing concurrent
writes, overwrites and deletes) leaves the database whole and the files in sync with it.

## Backups

`openSqliteMetadataStore` keeps the database in a folder of its own, inside the directory
you give it, with the snapshot and the copies set aside. **Unless you say otherwise, that
folder is backed up when any partition on the database is, and not when every partition is
excluded** (`osBackup: false` on its data store), so records go where their files need them.

`openSqliteMetadataStore(..., osBackup: true / false)` decides instead. Two things follow:

- With some partitions backed up and some not, the excluded ones' records are in the backup,
  though their files are not. After a restore, a record with no file is dropped.
- With the database excluded while some partitions are backed up, their files come back
  without content type, caller metadata and use counts, which only the records hold.

If you open the database yourself, with your own engine, you choose where its files are, and
excluding them is yours. iOS and macOS only: Android needs the app's backup rules, and a
browser backs nothing up.

## Pins

`pubspec.yaml` pins `cellar` and `idb_sqflite` by git commit, both our forks, and
`cellar_test` (the conformance battery) by the same commit as `cellar`. The fork of
`idb_sqflite` makes a range of a composite key one index seek on SQLite 3.15 and later
(upstream sorts the whole range: 0.4 ms per thousand entries, 1.3 s at 1,000,000);
[its pull request](https://github.com/novusinc/idb_sqflite/pull/1)
has the measurements. It also looks at the database's version once a transaction, not
once a store, and writes a record's index rows in one batch: a write makes 15 calls to
sqflite, not 21. When the pin moves, `metadataFormat` moves with it (a test checks), and
`tool/make_fixture.dart` writes a fixture for the new one; `test/fixtures_test.dart` opens
every fixture with today's code.

## Tests

`make check`: format, analyze, the VM tests (idb_shim's memory engine, SQLite, the kill and
fixture tests) and the browser tests (real IndexedDB and OPFS in Chrome).

MIT. Copyright (c) 2026 Novus Inc.
