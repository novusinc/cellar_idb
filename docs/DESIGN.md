# How cellar_idb keeps bytes and records in step

Created 2026-11-29 · Updated 2026-11-29 (the rebuild made exact and single-runner; a hot journal rolled back before the look)

This is the design of `cellar_idb`, for someone reviewing it or taking it over: what it
stores and where, how a file and its record are kept in agreement without a transaction
that spans both, what happens when the process is killed at each step, what a rebuild is
and when it runs, what was measured, and what is not done. The last section answers the
questions a reviewer is likely to ask.

**In one paragraph.** A cellar partition's bytes are files (or the browser's OPFS), and
everything else about an object (size, content type, times, use counts, the caller's
metadata) is one record in a database shared by every partition. A file write and a database
commit cannot be one atomic step, so the database, which is transactional, is also the
**journal** of what the files owe it: new bytes are staged where nothing can see them, one
transaction writes the record and a note that the key's file is owed, and the file is then
brought into line with the record. A process killed in between leaves the note, and the next
open finishes it before the backend is used. Nothing lists a partition in normal use.

## 1. Where things live

![Bytes go to a data store and records to one database, which is also the journal of what the files owe it](images/where-bytes-and-records-live.svg)

| Piece | What it is | Where |
| --- | --- | --- |
| `DataStore` | bytes only: an object is one file at its key. `FileDataStore` (native files), `OpfsDataStore` (browser) | cellar (the fork) |
| `.cellar_staged/` | a folder inside each data store for bytes that are not an object yet. A key's segment cannot begin with a dot, so no key can name it; `list` does not show it; `deletePrefix` and `sweepLeftovers` leave it alone | cellar (the fork), `DataStore.stage` and `promote` |
| `IdbFileMetadataStore` | the database: cellar's `FileMetadataStore`, and the journal (`JournaledMetadataStore`) | this package |
| `ComposedBackend` | a cellar `StorageBackend` and `UsageSource` for **one partition**, over one data store and the shared database | this package |
| `openSqliteMetadataStore` | opens the SQLite file and always returns a usable store (section 8) | this package, `cellar_idb_sqlite.dart` |
| `MetadataSnapshotter` | an hourly copy of every record, for what the bytes cannot say after the database is lost | this package |

**One database for every partition of a cellar**, with the partition in every key, so that
a move across partitions can be one transaction and a query can span partitions. **One data
store for each partition**, because a partition's folder has its own backup and OS-cache
rules.

### The database

Five object stores (IndexedDB through `idb_shim`: the browser's own on the web, SQLite
through `idb_sqflite` elsewhere, sembast in memory in tests). Layout version 2.

| Store | Key | Holds |
| --- | --- | --- |
| `records` | `[partition, key]` | `size`, `contentType`, `lastModified`, `lastAccessed`, `accessCount`, `lastUsed` (the later of written and read), `staged` (the staged object its bytes are promoted from), `metadata` (the caller's). Times are whole microseconds |
| `totals` | `partition` | `bytes`, `count`. Changed in the transaction of the record, so "how many bytes" is one row read and never a count or a sum |
| `operations` | auto-increment | the journal: `{partition, key}` or `{partition, prefix}`, and when. Nearly always empty |
| `rebuilds` | `partition` | whether the partition's records have been checked against its files in this database; for a rebuild that is not done, its generation, the last key it dealt with, which runner holds it and until when (a lease), the prefixes the cache changed meanwhile, and its counts |
| `changed` | `[partition, key]` | while a partition's rebuild is pending, the keys the cache changed since it became pending (section 6). Empty otherwise |

`records` has four indexes, each led by the partition so that every order is a range over
one partition: `[partition, lastModified]` (oldest written, and expiry), `[partition,
lastUsed]` (least recently used), `[partition, accessCount, lastUsed]` (least frequently
used) and `[partition, size]`. They are what `UsageSource.candidates` reads: the objects to
evict first are an index scan, with no listing.

## 2. The problem

Two stores, and no transaction that covers both. Whatever order the two writes are made in,
a crash between them leaves them disagreeing:

- bytes at the key first, then the record: a crash leaves **a file with no record**, and an
  overwrite leaves **a record that describes the bytes before them**;
- the record first, then the bytes: a crash leaves **a record with no file**.

The usual repair is to compare: list the files, read the records, fix the differences. The
first version of this package did that, at open when the database was new and every hour.
It does not work as the way to *keep* them in step, for two reasons that were measured, not
supposed.

1. **It cannot be exact.** The listing is older than the comparison. A write, a delete or
   an overwrite that lands between them is misjudged: a record committed after the listing
   looks like a record whose file is gone and is deleted; a file deleted after the listing
   looks like a file with no record and comes back as a record with no file. A grace
   period narrows this and does not close it, and depends on the clock.
2. **It does not scale and it blocks.** On SQLite, a comparison of 500,000 entries in one
   transaction took 119 s, every lookup made meanwhile waited for all of it, and the hourly
   pass held every record in memory (850 MB).

So comparing is kept for one job only, repairing a database that was lost (section 6), and
the two stores are kept in step by construction. Even that one job cannot trust a listing
that is older than the comparison; section 6 says how it is made exact without a clock.

## 3. The journal

![A write stages its bytes, commits a record and a note in one transaction, then renames the bytes into place; a kill at any point is finished by the next open](images/a-write-and-a-kill.svg)

The rule, for every operation that changes bytes:

1. **Stage.** New bytes go into the data store's staged folder (`DataStore.stage`), whole
   and flushed to disk. They are at no key and in no listing.
2. **Commit.** **One transaction** writes the record (which names the staged object), the
   partition's total, and a **note** that the key's file is owed
   (`JournaledMetadataStore.commitStaged`). A delete removes the record and writes the same
   note (`removeLogged`); a prefix delete removes the records under the prefix and writes
   one note for the prefix.
3. **Settle.** The file is brought into line with the record **as it is now**: read the
   record; if there is one and the staged object it names is still staged, rename it over
   the key (`DataStore.promote`, one atomic rename); if there is no record, delete the file.
4. **Clear.** The note is cleared, a moment later and many at once.

The record is the commit. Before step 2 the object does not exist (for an overwrite, the
previous object still does, untouched); after it, it does, and steps 3 and 4 are owed.

### What a kill leaves, and what the next open does

`ComposedBackend.open` runs `recover` before it returns, so the backend is never used
while anything below is outstanding.

| Killed | Left on the device | The next open |
| --- | --- | --- |
| during step 1 | a partial staged file | discards it (it is not in any record) |
| between 1 and 2 | staged bytes that no record names | discards them: the write never happened |
| between 2 and 3 | the record and the note; the bytes staged; the key holds the previous file, or none | reads the note, settles the key: the staged bytes are renamed over it |
| between 3 and 4 | everything in place, and the note | reads the note, settles the key (nothing is staged, so nothing to do), clears it |
| a delete, between 2 and 3 | no record, the note, the file | reads the note, settles the key: no record, so the file is deleted |
| a prefix delete, part way | no records under the prefix, the note, some of the files | reads the note, settles the prefix: files with no record are deleted |

**Invariant.** Once `open` has returned, and at every moment the backend is idle: every
record has a file of its size at its key, every file at a key has a record, nothing is
staged and nothing is owed. `test/support/in_step.dart` is that sentence as code, and the
crash and kill tests end by asserting it.

### A note names a place, not an action

The first idea was a log of actions ("promote X to K", "delete K") replayed in order. It is
wrong: with three notes for one key (written, deleted, written again), replaying them in
order, or replaying a stale one after a later write, deletes the last write.

A note says only *"the file at this key may not match its record"*. Settling a key reads
the record afresh and makes the file match it. So settling twice, settling late, and
settling in any order all end in the same place, and a note that is never cleared costs one
harmless repeat at the next open. This is what lets step 4 be lazy and batched (no extra
transaction per write), and what makes recovery a loop with no special cases.

### Order, and readers

- **File operations of one backend run one at a time, in the order they were asked for**,
  each reading the record inside its turn. Two writes to one key at once therefore commit
  in some order and settle to the later record; the earlier write's staged bytes, which no
  record names any more, are discarded as soon as its turn has run.
- **A read of a key waits for the operation owed for it.** Between a commit and its settle
  the key holds the previous bytes; a reader that started in that moment waits, and then
  reads the new ones.
- **A settle that fails** (a disk error) leaves its note. The next read of the key tries
  again first, and so does the next open.
- **Two backends over the same stores** (two browser tabs) each have their own queue.
  Operations on one key from both are the caller's to serialize, as cellar's
  `StorageBackend` contract says of every backend ("the caller is responsible for
  serializing writes to the same key"). `open(staleAfter:)` is for that case: a tab that
  opens leaves alone notes and staged bytes younger than that, which another tab may be
  working on.

### Each operation

| Operation | Staged | The transaction | Settled by |
| --- | --- | --- | --- |
| `write`, `writeStream` | the bytes | record (naming them) + total + note | rename over the key |
| `importFile` | the file: by rename when `move` and the same volume, else a copy | the same | rename over the key. If the commit fails and the file was moved in, it is **given back** (`returnStaged`): it may be the only copy |
| `copy` | a copy of the source's bytes | the same, with the source's content type and metadata, and none of its use (the source is found by a lookup, so one whose record is not back yet is copied) | rename over the key |
| `delete` | nothing | remove the record + total + note. **The note is written even with no record**: a file may be at the key with none (put there from outside, or one whose record a rebuild has not brought back yet), and after a delete nothing is at the key | delete the file |
| `deletePrefix` | nothing | remove the records under the prefix + total + one note, written even with none, as for `delete` | delete the files under the prefix that have no record (the records are read again after the files are listed, so a write that landed meanwhile keeps its file) |
| `updateMetadata`, `patchMetadata` | nothing | the record only (while a rebuild is pending, a lookup first, which brings back a record that is not back yet) | nothing: no bytes change, no note |
| `read`, `readStream`, `readRange`, `materialize` | nothing | none (a use is noted afterwards, throttled, never failing the read) | nothing |

A key is validated before anything is staged, so a refused key leaves nothing behind. A
commit that fails discards the staged bytes: no record names them.

### Durability

- Staged bytes are flushed (`fsync`) before the commit, so a committed record never names
  bytes that are only in a write cache.
- The commit is the database's: SQLite's journal, IndexedDB's transaction. This package
  changes no durability setting.
- **A rename is not on the disk the moment it returns.** After a power cut a promotion can
  be undone although its note was already cleared: the bytes are back in the staged folder,
  the record names them, nothing is owed. So `recover` never discards staged bytes on sight:
  for any that have no note it asks the records (`keysNamingStaged`, one walk of the
  partition's records, made only when such bytes exist), and settles the key of any that a
  record names. A test builds exactly that state.

## 4. Recovery at open

```
recover(olderThan):
  for each note of this partition (older than olderThan), oldest first:
      settle its key, or its prefix
  clear those notes
  for each staged object left (older than olderThan, and not one this backend is committing):
      if a record names it: settle that record's key      (the power cut above)
      else:                 discard it                     (a write that never committed)
```

Its cost is the work that was interrupted, not the size of the cache: measured, 2.5 ms with
nothing owed and 38 ms with 100 notes owed, over 2,000 objects. The one part that grows
with the partition is `keysNamingStaged`, and it runs only when staged bytes were left with
no note.

`reconcile` (which cellar's lifecycle calls before each timed pass) runs the same `recover`
with a grace of a minute, for what a process that died elsewhere (another tab) left owed.

After `recover`, `open` takes up a rebuild that is pending (section 6), or, when there is
none, makes the **spot check** of section 5: the sixteen oldest records, looked at for a
file that is gone. It is a read of an index and sixteen looks at a file.

## 5. What the journal cannot know

The journal covers every change the cache makes. It cannot see changes made from outside:

- **A file removed from outside** (the OS clearing a cache folder, a user, a cleaner). A
  read that finds no file for a record drops the record, tells `onLost`, and throws
  `FileNotFoundError`, so the cache stops offering what it does not have. **The open, and
  each timed pass, also look at the sixteen oldest records** (the spot check); if one has
  no file, the partition is marked for a rebuild, since such a purge rarely takes one file.
  The open looks because the OS clears caches while the application is closed, and the
  lifecycle's first timed pass comes an hour after the open, which a short session never
  reaches. A partition whose files are all there costs no listing.
- **A file put at a key from outside** is not an object. Nothing looks for one.
- **The database lost or replaced.** Every file is then without a record. That is what a
  rebuild is for.

## 6. Rebuild

![A rebuild walks the files and the records once in key order, a page at a time, leaves alone what the cache changed meanwhile, and writes down how far it got](images/a-rebuild-in-key-order.svg)

**When it runs.** Only when a partition's records may not match its files: the database is
new (first install, where it finds nothing), it was lost or set aside and made again
(section 8), its consistency check failed, or the spot check found files gone (section 5).
Never as routine and never on a timer: a timed pass starts one only when its spot check
finds a file gone. Whether one is pending is a row of the database (`rebuilds`): a
partition with no row is pending from the start, which is exactly what a new database looks
like, so nothing has to remember to ask for it. `markRebuildNeeded` marks a partition
again. `rebuild` on a partition that is in line leaves it as it is.

**What it does.** It is a repair, not a reload: it reads the partition's files and its
records **once, both in the order of their keys**, compares them key by key, and changes
only what differs.

- a file with no record gets one: its key, size and time from the file, and its content
  type, caller metadata and use counts from the latest snapshot if the snapshot has that
  key at that size;
- a record with no file is dropped;
- a record whose size is not its file's takes the file's size and time;
- a file and a record that agree need nothing.

A partition that is in line costs one listing and one read of its records, and writes
nothing. After a lost database every file is without a record, so every record is made.

### Changes the cache makes while it walks

The listing is taken once, before the walk, and the walk of a large partition takes
minutes, while the application goes on writing and deleting; the journal settles a change
and clears its note in about a second. So when the walk reaches a key, the listing may
describe a file the cache has since replaced or deleted. Two cases, each now a test:

- a file deleted after the listing (the application deleted it, or evicted it) looks like
  a file with no record, and would be **given a record for bytes that are gone**;
- a record whose bytes landed after the listing looks like a record whose file is gone, and
  would be **dropped, leaving its file with no record**.

The first version guarded against the second with a grace period on when a record was
committed, which depends on the clock and on a write settling within the minute, and
against the first not at all. The rule now:

1. **While a partition's rebuild is pending, the database notes every key the cache
   changes** (`changed`, written in the transaction of the change itself; a prefix goes in
   the partition's row). The notes are dropped in the rebuild's last transaction, and
   nothing is noted once it is done.
2. **Marking a partition notes the keys of the file operations still owed**, whose files
   may change after the listing.
3. **The listing is from after the mark.** The rebuild listens to its listing only once it
   has taken the rebuild, and a mark after that stops it at its next page; `ComposedBackend`
   lists when the listing is listened to.
4. **The rebuild leaves alone every noted key, and every key with a file operation owed.**

So for a key that is not noted, nothing but the outside world has changed its file or its
record since before the listing was taken: what the listing says of the file is still
true, and the rebuild's decision is exact. A noted key needs nothing from the rebuild,
because the journal has kept its file and its record in step. **No clock and no grace
period decide anything.** A test commits a record, moves the clock on by an hour, and lands
its file after the listing: the record is kept.

### Operations on a key whose record is not back yet

While a lost database is rebuilt, an object can be on the device with no record yet. Every
operation finds it:

- a lookup (`head`, `exists`) finds no record, looks for the file, and makes its record at
  once (`adopt`, with the same restore from the snapshot), unless the cache changed that
  key meanwhile;
- `copy`, `updateMetadata` and `patchMetadata` look it up first;
- `delete` and `deletePrefix` write their note even when there is no record to remove, so
  the file goes and the walk does not bring it back (this was a bug: a delete in that
  moment was undone by the walk);
- a read reads the file, as always.

So an object that is on the device is never reported missing, and one that was deleted
stays deleted. What is incomplete until the rebuild finishes is only the partition's total,
which counts the records that are back so far, and `list`, which shows those.

### One runner at a time

- **In one store**, a second call gets the run in hand.
- **Across connections to one database** (browser tabs; two processes on a desktop), the
  runner holds a **lease** in the partition's row, renewed by every page. Another
  connection that finds a lease less than 30 s old does not run, and is told so
  (`RebuildState.heldElsewhere`); `ComposedBackend` looks again once the lease could have run
  out, and so does every open and timed pass.
- A runner that is killed leaves its lease, which runs out. One that is stopped (its
  backend disposed) gives it up at once.
- A runner whose rebuild was **marked again** (a new generation) or **taken over** stops at
  its next page without writing; its backend begins again with a new listing.
- A lease that ends further ahead than a lease is long was written by a clock that has
  since been put back, and counts as run out.

Two runners at once would be wasteful, not wrong: every page decides in its own
transaction, from the database as it is.

### Built for being interrupted

- **In pages.** A page is one transaction that writes at most 50 records, or looks at 1,000
  keys with nothing to write. Anything else that wants the database waits for the page in
  hand and no longer.
- **It writes down how far it got**, in the transaction of each page: the last key dealt
  with. An application that is closed in the middle goes on **after that key** at the next
  open; it does not start again. A test kills the process during a rebuild of 40,000 files
  and checks that the second run begins past where the first stopped. An application that
  is open for a few seconds at a time still finishes it, a few pages a session.
- **It runs in the background.** `ComposedBackend.open` starts it and returns; `rebuilt`
  completes when it is done.

### What it costs

Measured over 50,000 real files of 1 KiB, SQLite on this Mac, with nothing else running
(`tool/bench_rebuild_cost.dart`):

| | The rebuild | Listing the files, within it |
| --- | --- | --- |
| A lost database: every record made | 12.1 s | 2.0 to 2.5 s |
| A partition in step: nothing to change | 3.0 s | 2.0 to 2.5 s; the database's part is 0.22 s |
| 1%, 10%, 50% of the records missing (the database's part) | 0.39 s, 1.21 s, 5.19 s | |

So a rebuild is **one walk** (about 0.2 s of database for 50,000 records, and about 2 s to
list the files) **plus about 0.19 ms for each record it puts right**. It grows with the
number of files and with what there is to put right, and with nothing else. After a lost
database it is mostly the database (80%: each record made with its four index entries, and
a flush of the disk for each page). For a partition that needs nothing it is mostly the
listing (90%).

With a client using the database as fast as it can meanwhile, a lost database of 100,000
files took 28 s and one of 500,000 took 166 s, in the background. A partition of this
application holds far fewer: a gigabyte of files of 100 KB to 1 MB is 1,000 to 10,000 of
them, a rebuild of 0.3 to 3 s here.

**Energy.** The work is done once per loss of the database, and is the figures above; a
pause between pages (`rebuildPause`) spreads it and does not reduce it. Pages smaller than
50 would cost more, since each is a flush of the disk. Nothing runs on a timer: a timed
pass looks at sixteen records and lists nothing.

### Why a page is 50 writes

Measured at 50,000 records, SQLite on a Mac. "Alone" is the rebuild with nothing else using
the database; "in use" is the same with a client looking up and committing as fast as it is
answered, and what that client waited for a lookup.

| Records written per page | Alone | In use | A lookup meanwhile waits (p50, p95) |
| --- | --- | --- | --- |
| 1 | 92 s | 147 s | 1.6 ms, 3.9 ms |
| 5 | 28 s | 34 s | 2.4 ms, 3.8 ms |
| 10 | 22 s | 25 s | 3.8 ms, 5.4 ms |
| 20 | 18 s | 19 s | 6.3 ms, 9.7 ms |
| 50 | 14 s | 15 s | 13 ms, 22 ms |
| 100 | 13 s | 11 to 12 s | 20 ms, 24 ms |
| 500 | 10 s | 10.5 s | 103 ms, 141 ms |
| 5,000 | 10 s | 8.7 s | 864 ms, 916 ms |

The cost of a page is about 1.7 ms however small it is (the transaction, and the flush of
the disk at its commit), and each record about 0.2 ms on top. Below 50 the rebuild slows
fast (a page of one is 92 s for what 50 does in 14 s) and so does the energy it takes,
since each page is a flush of the disk; above 50 it is barely faster and a lookup waits for
the page in hand. At 50, a lookup waits less than one frame.

### What it does not do yet

The files are listed whole and sorted in memory before the walk (`DataStore.list`), so a
run that is resumed lists again, and the list is held in memory. For a partition of
hundreds of thousands of files, a `DataStore` listing that is itself in key order and can
start after a key would remove both (section 10).

## 7. The snapshot

The bytes say an object's key, size and time. They do not say its content type, the
caller's metadata or how often it was used. `MetadataSnapshotter` writes every record to
one gzipped file (one JSON object a line, in key order, written to a temp and renamed, so
what is on disk is always a whole one), at most hourly and when the application asks.
Measured: 54 KiB for 2,000 records, 537 KiB for 20,000. It is JSON so that it does not
depend on the database's own format.

A rebuild takes from it what the bytes do not say, for a file of the same size. It is
**not written while a rebuild is unfinished**: a database that was just made is empty, and
a snapshot of it would replace the one the rebuild restores from. Native only for now; the
browser's goes into OPFS with the web store.

## 8. Protecting the database file

The records are the only copy of the metadata, so the file must survive a change of the
package under it. `idb_sqflite` 1.5.3 loses rows **without an error** in two ways, both
reproduced by this package's tests on a real file:

- a file whose internal version is newer than the package knows is **emptied**: its
  downgrade hook deletes the database (a rollback does this, or a second app on the file);
- a file whose `__version` row is wrong has its bookkeeping tables **dropped and made
  again**.

`openSqliteMetadataStore` therefore:

1. **Looks first**, read only and without `idb_sqflite` (`inspectSqliteFile`). A file that
   would be damaged, or is not a database, is **set aside whole** (`.quarantined-<time>`,
   the newest kept for 30 days) and a new database is made, which the backends rebuild.
   **A process killed in the middle of a transaction leaves SQLite's rollback journal**,
   which only a connection that may write can roll back: read only, every read fails
   (`SQLITE_READONLY_ROLLBACK`). So when the journal is there, the file is first opened
   with plain sqflite (no version, no hook: SQLite's own recovery, what any open does) and
   read once, which rolls it back. Without this, a kill in the middle of a commit set a
   healthy database aside as "not a database": found by the kill test, which did it now
   and then, and now a test of its own (a child process killed in the middle of a large
   transaction, with the journal on disk).
2. **Opens through `GuardedDatabaseFactory`**, which throws in place of deleting, so a file
   that changed between the look and the open is refused too.
3. **Copies the file aside before the first open after a change of format**
   (`metadataFormat`: this package, the `idb_sqflite` it is pinned to, the layout). One
   copy, kept until the store has opened and passed its check on three later launches and
   seven days.
4. **Checks after the open** (`check`: the totals' counts add up to the number of records,
   none is negative, a sample decodes). A failure marks every partition for a rebuild,
   which ends by counting the records and putting a wrong total right.
5. **Returns a usable store in every case.** A file that will not open twice running is
   set aside as well.

A fixture database for every `idb_sqflite` this package was pinned to (and one written by
the released 1.5.3) is opened by the tests with the code of the day.

## 9. Measurements

SQLite through `sqflite_common_ffi`, macOS (Apple M1 Pro), real files, unless said. A phone
was not measured, and neither was Windows or Linux.

| | |
| --- | --- |
| A write through the backend (stage, commit, promote) | 2.4 ms, against 2.0 ms for bytes at the key and then a record, with no journal |
| A read | 0.16 ms |
| `head` | 0.09 ms |
| A delete | 1.4 ms |
| An open, nothing owed | 2.5 ms |
| An open, 100 operations owed | 38 ms |
| The next five to evict, at 1,000,000 records | 0.4 to 0.8 ms (with our fork of `idb_sqflite`; 0.4 to 2.2 s with 1.5.3) |
| A rebuild of 50,000 files with no records, nothing else running | 12.1 s, of which 2 to 2.5 s listing the files |
| A rebuild of 50,000 / 100,000 / 500,000 files with no records, the database in use meanwhile | 15 s / 28 s / 166 s, in the background |
| A lookup made during that rebuild | p50 12 to 15 ms, p95 17 to 22 ms |
| A rebuild of 50,000 files with nothing to change | 3.0 s, of which 0.22 s the database |
| Listing 20,000 / 50,000 real files | 0.9 s / 2.0 to 2.5 s |
| In Chrome, on real IndexedDB: the next five to evict at 1,000,000 records | 0.2 ms |

The same comparison done the first way, for the record: one transaction, 119 s at 500,000
entries, a lookup waiting 118 s.

**Calls to SQLite.** With `sqflite` on iOS and Android each call is a round trip over the
plugin's platform channel (with `sqflite_common_ffi`, here and on desktops, a message to a
background isolate). A transaction's `BEGIN` and `COMMIT` are calls of their own, and the
commit is where the disk is flushed. Counted with sqflite's logger:

| Operation | Calls |
| --- | --- |
| A write through the backend (the commit, the settle's read of the record, its share of the batched clear) | 21 |
| A lookup (`head`) | 4 |
| A read | none; the use it notes is one small transaction, at most once a minute for an object |
| A delete | 26 |
| A rebuild, for each record made | 7.3 |
| A rebuild, for each record already in step | 0.014 |

Most of a write's calls are `idb_sqflite`'s translation of one IndexedDB transaction into
SQL (a look at each object store, the index rows in a batch). They are cheap here; on a
phone they are the figure to measure first.

## 10. Limits, and what is not done

- **A phone was not measured.** With `sqflite` on **iOS and Android alike**, each call to
  the database (each statement `idb_sqflite` issues, and the `BEGIN` and `COMMIT` of each
  transaction) is a round trip over the plugin's platform channel to the platform's own
  thread; a commit was about 10 ms on an Android emulator against about 1.7 ms here.
  Section 9 counts the calls of each operation. A rebuild there will be several times slower
  than the figures above, which is why it is in the background, resumable, and not needed
  for a lookup to succeed. The factory is the application's to pass: `sqflite_common_ffi`
  also runs on iOS and Android (SQLite through `dart:ffi`, each call a message to a
  background isolate, no platform channel), and is the one to measure against it.
- **The file listing is whole and in memory** (section 6). A `DataStore.list` in key order
  that can start after a key would let a resumed rebuild skip what it has done on the file
  side too, and hold one directory's names at a time.
- **Two backends over one store** (two tabs) need the caller to serialize operations on one
  key. The app this was built for does, with Web Locks.
- **A move across partitions** is a copy and a delete, as in cellar. The database could do
  it as one transaction and one logged rename; it is not written.
- **The snapshot is native only.**
- **Compiled to WebAssembly** (dart2wasm, Dart 3.14), an `await` in the right-hand side of
  `&&` never completed when the left-hand side was false: a lookup that found a record
  hung. The code keeps every such await a statement of its own, with a comment where it
  matters, and the browser tests run both as JavaScript and as WebAssembly, which is how it
  was found.
- **`list` and the totals are incomplete while a rebuild is pending** (section 6).
- A cap enforced on write may be exceeded while a rebuild is pending, since the total does
  not yet count the files whose records are not back.

## 11. Questions

**Why not put the bytes in the database? Then one transaction covers both.**
Bytes then pass through the database: no streaming to and from a file, no range read
without loading, no path or `Blob` to hand a player or an upload, and a database of
gigabytes. cellar's own `IndexedDbBackend` does this and `materialize` has to read every
chunk into the page.

**Why not write the bytes to the key and then the record, and repair after a crash?**
That is the first version, and section 2 is why it was replaced: the repair cannot be
exact, and it is a listing of everything.

**Why not give each write a file of its own name and never rename?**
It works for crashes (a record names its file; an unnamed file is rubbish), and it was
considered. It costs a lookup of the record for every read (the path is no longer the key),
and after the database is lost a file's name must still say its key, or the keys of
everything written since the last snapshot are gone. Staging into a folder and renaming
over the key keeps *the path is the key*, which is what makes a lost database
recoverable from the files alone.

**Why is the note cleared later, and what if it never is?**
Clearing it is a transaction of its own; doing it at once would double the commits of every
write. A note left behind costs one settle at the next open, which finds the key already in
line. Notes of a burst are a run of numbers and go in one range delete.

**What if the promotion fails, or the process dies in it?**
The record is committed and the note stands. The rename is atomic, so the key holds the old
bytes or the new, never a mixture. The next read of the key, and the next open, settle it.

**Does a reader ever see the old bytes with the new record?**
Not through one backend: a read of a key waits for the operation owed for it. Through two
backends over one store (two tabs), yes for the moment between a commit and its rename,
unless the caller serializes operations on a key, which cellar asks of callers anyway.

**How do I know a file with no record is not a write in progress?**
Because a write in progress is staged, not at a key. A file at a key with no record and no
note is a file that lost its record (or was put there from outside).

**What does a rebuild trust: the files or the records?**
The files for what bytes say (that the object exists, its size, its time), the records for
everything else, and the snapshot for everything else when the record is gone.

**Why must the rebuild's listing be in key order?**
So that files and records can be compared in one pass with a page of memory, and so that
"how far it got" is one key. A listing that is not in order is refused with an
`ArgumentError`, not silently mishandled.

**Why is a rebuild's page 50 writes?**
Section 6 has the table: the wait for anything else is the page in hand, a bigger page is
barely faster, and a smaller one is much slower and takes more energy, since each page is a
flush of the disk.

**What stops a rebuild and a write from fighting over a key?**
While a rebuild is pending, every change the cache makes is noted in the database, in the
transaction of the change, and the rebuild leaves noted keys alone, along with any key the
journal owes an operation for. Its listing is taken after the partition was marked. So the
rebuild only ever decides about a key nothing but the outside world has touched since
before its listing, and every decision is in a transaction that reads the record again
(section 6). A write goes through the journal as always.

**Why no grace period, and no clock?**
The first version left alone records committed in the minute before the rebuild began. That
depends on the clock (a clock put back, or a write that settles more than a minute after its
commit because the queue was long or the app was suspended, defeats it), and it did nothing
for a file deleted after the listing, which came back as a record with no file. Noting the
changes is exact and needs neither. The only clock left in the rebuild is the lease's, and a
wrong one there costs a delay or a second runner, never a wrong record.

**What if two tabs, or two processes, rebuild at once?**
They do not: the runner holds a lease in the partition's row, renewed by each page, and a
second connection that finds it fresh leaves the rebuild alone. If the lease is wrongly
thought to have run out, the old runner stops at its next page, which checks that the
rebuild is still its own; and even two runners at once would be wasteful, not wrong, since
each page decides from the database as it is, in its own transaction.

**Does it run every hour?**
No. The timed pass (cellar's lifecycle, hourly by default) and the open make the spot
check: sixteen of the oldest records, looked at for a file that is gone. A rebuild runs only
when that finds one, when the database is new or failed its check, or to finish one that was
cut short.

**Is anything listed in normal use?**
No. Tests wrap the backend and the data store, count listings, and assert zero across
writes, overwrites, deletes, an eviction pass and a timed pass of a healthy partition.

**How do I know the guarantees hold?**
Each is a test, and each test was checked by breaking the code it guards and watching it
fail (54 mutations; where a test passed with the guarantee broken, as five did at first,
the test was rewritten, or one written, until it did not). `test/scenarios_test.dart` runs
seeded lives of an application against a model of what may be at each key: one tab or
two, callers writing, reading, copying, deleting and signing out at once, kills at any point
of any operation, sessions cut short in the middle of a rebuild, files removed from outside
while it runs and while it is closed, the database deleted or corrupted, the snapshot
deleted, files appearing with no record. Every read must return a version the model
allows; after every open nothing is owed or staged; after every session that ran its course
every record has its file and every file its record; after every seed and a full rebuild,
everything is exactly in step. Writing its model found the delete of section 6 that a
walk undid; running it found the delete of section 3 that left a file put there from
outside; and the kill test, run again and again, found the journal of section 8. `test/crash_windows_test.dart` makes each kill of section 3
happen with a data store that dies at a chosen step. `test/kill_test.dart` sends a real
`SIGKILL` to a process doing concurrent writes, overwrites and deletes, six times, and
after each asserts the invariant, that every object's bytes are those of the version its
record names, and that every acknowledged operation is exactly what is there. The same
store tests run on sembast, SQLite and real IndexedDB in Chrome (as JavaScript and as
WebAssembly), and
the backend passes cellar's own conformance battery over files and over OPFS.

**What changed in cellar for this?**
Three things, each a pull request to the fork: the conformance battery as a package of its
own, `cellar_test`, so that a backend outside cellar can run it; `FileMetadataStore.rebuild`
taking the partition; and the two-step write on `DataStore` (`stage`, `promote`,
`discardStaged`, `listStaged`, `stageFile`, `returnStaged`). The one-step `write` is
unchanged, and nothing in cellar's core depends on this package.
