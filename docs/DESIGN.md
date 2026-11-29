# How cellar_idb keeps bytes and records in step

Created 2026-11-29 · Updated 2026-11-29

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

Four object stores (IndexedDB through `idb_shim`: the browser's own on the web, SQLite
through `idb_sqflite` elsewhere, sembast in memory in tests).

| Store | Key | Holds |
| --- | --- | --- |
| `records` | `[partition, key]` | `size`, `contentType`, `lastModified`, `lastAccessed`, `accessCount`, `lastUsed` (the later of written and read), `committedAt`, `staged` (the staged object its bytes are promoted from), `metadata` (the caller's). Times are whole microseconds |
| `totals` | `partition` | `bytes`, `count`. Changed in the transaction of the record, so "how many bytes" is one row read and never a count or a sum |
| `operations` | auto-increment | the journal: `{partition, key}` or `{partition, prefix}`, and when. Nearly always empty |
| `rebuilds` | `partition` | whether the partition's records have been checked against its files in this database, the last key a rebuild dealt with, and its counts |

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
   period narrows this and does not close it.
2. **It does not scale and it blocks.** On SQLite, a comparison of 500,000 entries in one
   transaction took 119 s, every lookup made meanwhile waited for all of it, and the hourly
   pass held every record in memory (850 MB).

So comparing is kept for one job only, repairing a database that was lost (section 6), and
the two stores are kept in step by construction.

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
| `copy` | a copy of the source's bytes | the same, with the source's content type and metadata, and none of its use | rename over the key |
| `delete` | nothing | remove the record + total + note | delete the file |
| `deletePrefix` | nothing | remove the records under the prefix + total + one note | delete the files under the prefix that have no record (the records are read again after the files are listed, so a write that landed meanwhile keeps its file) |
| `updateMetadata`, `patchMetadata` | nothing | the record only | nothing: no bytes change, no note |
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

## 5. What the journal cannot know

The journal covers every change the cache makes. It cannot see changes made from outside:

- **A file removed from outside** (the OS clearing a cache folder, a user, a cleaner). A
  read that finds no file for a record drops the record, tells `onLost`, and throws
  `FileNotFoundError`, so the cache stops offering what it does not have. Each timed pass
  also looks at the sixteen oldest records; if one has no file it marks the partition for a
  rebuild, since such a purge rarely takes one file.
- **A file put at a key from outside** is not an object. Nothing looks for one.
- **The database lost or replaced.** Every file is then without a record. That is what a
  rebuild is for.

## 6. Rebuild

![A rebuild walks the files and the records once in key order, a page at a time, and writes down how far it got](images/a-rebuild-in-key-order.svg)

**When it runs.** Only when a partition's records were never checked against its files in
this database: the database is new (first install, where it finds nothing), it was lost or
set aside and made again (section 8), its consistency check failed, or a timed pass found
files gone. Never as routine. Whether it is needed is a row of the database (`rebuilds`):
a partition with no row is pending from the start, which is exactly what a new database
looks like, so nothing has to remember to ask for it.

**What it does.** It reads the partition's files and its records **once, both in the order
of their keys**, and compares them key by key:

- a file with no record gets one: its key, size and time from the file, and its content
  type, caller metadata and use counts from the latest snapshot if the snapshot has that
  key at that size;
- a record with no file is dropped;
- a record whose size is not its file's takes the file's size and time;
- a file and a record that agree need nothing.

**It leaves alone what a writer may be in the middle of**: a record committed since just
before this run began (each record carries `committedAt`; the file's own time is no guide,
since a file moved in keeps the time it had), and any key the journal owes an operation
for. New bytes are staged, never put at a key, before their record exists, so a file at a
key with no record and nothing owed has lost its record, however new it is.

**It is built for being interrupted.**

- **In pages.** A page is one transaction that writes at most 50 records, or looks at 1,000
  keys with nothing to write. Anything else that wants the database waits for the page in
  hand and no longer.
- **It writes down how far it got**, in the transaction of each page: the last key dealt
  with. An application that is closed in the middle goes on **after that key** at the next
  open; it does not start again. A test kills the process during a rebuild of 40,000 files
  and checks that the second run begins past where the first stopped.
- **It runs in the background.** `ComposedBackend.open` starts it and returns; `rebuilt`
  completes when it is done.
- **The cache is right while it runs.** A lookup (`head`, `exists`) that finds no record
  while the rebuild is pending looks for the file, and if it is there makes its record at
  once (`adopt`, with the same restore from the snapshot). So an object that is on the
  device is never reported missing because the rebuild has not reached it. What is wrong
  until the rebuild finishes is only the partition's total, which counts the records that
  are back so far, and `list`, which shows those.

**What it costs** (SQLite on a Mac, section 9). Between 0.24 and 0.33 ms for each record
that has to be made, which is index maintenance: 12 s for 50,000 files, 28 s for 100,000,
166 s for 500,000, in the background, while a lookup made meanwhile waits 12 to 15 ms. A pass over a
partition that needs nothing takes 0.4 s for 50,000 and 4.7 s for 500,000. The energy it
uses is that of the work, once per loss of the database; pausing between pages
(`rebuildPause`) spreads it and does not reduce it.

**Why a page is 50 writes.** Measured at 50,000 files, with a client looking up and
committing as fast as it is answered:

| Records written per page | The rebuild takes | A lookup meanwhile waits (p50, p95) |
| --- | --- | --- |
| 50 | 11.8 s | 11 ms, 13 ms |
| 100 | 11.7 s | 21 ms, 27 ms |
| 250 | 10.7 s | 52 ms, 68 ms |
| 500 | 10.5 s | 103 ms, 141 ms |
| 1,000 | 10.5 s | 205 ms, 250 ms |
| 2,000 | 9.8 s | 367 ms, 469 ms |
| 5,000 | 8.7 s | 864 ms, 916 ms |

A larger page buys little speed (a quarter less time from 50 to 5,000) and costs the wait
in full, because the wait is the page in hand. At 50 a lookup waits less than one frame.

**What it does not do yet.** The files are listed whole and sorted in memory before the
walk (`DataStore.list`), so a run that is resumed lists again: measured, 0.9 s for 20,000
real files, and the list is held in memory. For a partition of hundreds of thousands of
files, a `DataStore` listing that is itself in key order and can start after a key would
remove both (see section 10).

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
| A rebuild of 50,000 / 100,000 / 500,000 files with no records | 12 s / 28 s / 166 s, in the background |
| A lookup made during that rebuild | p50 12 to 15 ms, p95 17 to 22 ms |
| A rebuild pass with nothing to change, 50,000 / 500,000 | 0.4 s / 4.7 s |
| Listing 20,000 real files | 0.9 s |
| In Chrome, on real IndexedDB: the next five to evict at 1,000,000 records | 0.2 ms |

The same comparison done the first way, for the record: one transaction, 119 s at 500,000
entries, a lookup waiting 118 s.

## 10. Limits, and what is not done

- **A phone was not measured.** On Android, `sqflite` crosses a platform channel for each
  statement (a commit was about 10 ms on an emulator, against 1 ms here), so a rebuild
  there will be several times slower than the figures above. That is why it is in the
  background, resumable, and not needed for a lookup to succeed.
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
Section 6 has the table: the wait for anything else is the page in hand, and a bigger page
is barely faster.

**What stops a rebuild and a write from fighting over a key?**
The rebuild writes inside transactions that read the record again, skips a record
committed since it began, and skips a key the journal owes an operation for. A write goes
through the journal as always.

**Is anything listed in normal use?**
No. Tests wrap the backend and the data store, count listings, and assert zero across
writes, overwrites, deletes, an eviction pass and a timed pass of a healthy partition.

**How do I know the guarantees hold?**
Each is a test, and each test was checked by breaking the code it guards and watching it
fail (37 mutations; where a test passed with the guarantee broken, as three did at first,
the test was rewritten until it did not). `test/crash_windows_test.dart` makes each kill of section 3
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
