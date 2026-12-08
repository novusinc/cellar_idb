# How cellar_idb keeps bytes and records in sync

Created 2026-11-29 · Updated 2026-12-02 (an import can be given its CRC-32; an index over the digest in the metadata, `withMd5`; the notes of use grouped, and what deletes issued together cost; a directory written by `FileSystemBackend` is reported when this backend adopts it (E41); what the key layout costs, measured, and the sweep's figures corrected; the settles of a burst grouped (E40); `repaired` waits for the sweep it was asked for (E39); a whole sweep at every open; what the walk holds, measured; a checksum in each record; writes and reads in groups; folder flushes off the calling isolate; fewer statements a write; the repair made incremental: a routine sweep, a listing in key order, one runner by the platform's lock; folders flushed)

This is the design of `cellar_idb`, for someone reviewing it or taking it over: what it
stores and where, how a file and its record are kept in agreement without a transaction
that spans both, what happens when the process is killed at each step, what a repair is
and when it runs, what was measured, and what is not done. The last section answers the
questions a reviewer is likely to ask.

**In one paragraph.** A cellar partition's bytes are files (or the browser's OPFS), and
everything else about an object (size, content type, times, use counts, the caller's
metadata) is one record in a database shared by every partition. A file write and a database
commit cannot be one atomic step, so the database, which is transactional, is also the
**journal** of what the files owe it: new bytes are staged where nothing can see them, one
transaction writes the record and a note that the key's file is owed, and the file is then
made to match the record. A process killed in between leaves the note, and the next
open finishes it before the backend is used. Nothing lists a partition to keep it in sync;
the one listing is the sweep at each open, which looks for what the outside world changed.

How file systems, caches and storage engines solve the same problem, what that says about
this design, and the options it suggests, are in [PRIOR_ART.md](PRIOR_ART.md).

## 1. Where things live

![Bytes go to a data store and records to one database, which is also the journal of what the files owe it](images/where-bytes-and-records-live.svg)

| Piece | What it is | Where |
| --- | --- | --- |
| `DataStore` | bytes only: an object is one file at its key. `FileDataStore` (native files), `OpfsDataStore` (browser). It can walk its keys in order, from after a key (`listInOrder`), one folder's names at a time | cellar (the fork) |
| `.cellar_staged/` | a folder inside each data store for bytes that are not an object yet. A key's segment cannot begin with a dot, so no key can name it; `list` does not show it; `deletePrefix` and `sweepLeftovers` leave it alone | cellar (the fork), `DataStore.stage` and `promote` |
| `IdbFileMetadataStore` | the database: cellar's `FileMetadataStore`, and the journal (`JournaledMetadataStore`) | this package |
| `ComposedBackend` | a cellar `StorageBackend` and `UsageSource` for **one partition**, over one data store and the shared database | this package |
| `openSqliteMetadataStore` | opens the SQLite file and always returns a usable store (section 8) | this package, `cellar_idb_sqlite.dart` |
| `MetadataSnapshotter` | an hourly copy of every record, for what the bytes cannot say after the database is lost | this package |

**One database for every partition of a cellar**, with the partition in every key, so that
a move across partitions can be one transaction and a query can span partitions. **One data
store for each partition**, because a partition's folder has its own backup and OS-cache
rules.

**The database's folder and backups.** On a device `openSqliteMetadataStore` keeps the
database in a folder of its own, backed up when any partition on it is (those objects need
their records) and left out when every partition is, unless the caller says (`osBackup`).
Which partitions are backed up is kept beside the database, so one that is opened late, or
not in this run, still counts. Records of excluded partitions in a backed-up database are
dropped by the repair after a restore, their files not being there.

### The database

Five object stores (IndexedDB through `idb_shim`: the browser's own on the web, SQLite
through `idb_sqflite` elsewhere, sembast in memory in tests). Layout version 2.

| Store | Key | Holds |
| --- | --- | --- |
| `records` | `[partition, key]` | `size`, `contentType`, `lastModified`, `lastAccessed`, `accessCount`, `lastUsed` (the later of written and read), `staged` (the staged object its bytes are promoted from), `checksum` (the CRC-32 of its bytes, when they passed through to be summed), `metadata` (the caller's). Times are whole microseconds |
| `totals` | `partition` | `bytes`, `count`. Changed in the transaction of the record, so "how many bytes" is one row read and never a count or a sum |
| `operations` | auto-increment | the journal: `{partition, key}` or `{partition, prefix}`, and when. Nearly always empty |
| `repairs` | `partition` | whether the partition's records have been checked against its files in this database; for a repair that is not done, its generation, the last key it dealt with, whether it is a routine sweep, the prefixes the cache changed meanwhile, and its counts; when the last one finished |
| `changed` | `[partition, key]` | while a partition's repair is pending, the keys the cache changed since it became pending (section 6). Empty otherwise |

`records` has five indexes, each led by the partition so that every order is a range over
one partition: `[partition, lastModified]` (oldest written, and expiry), `[partition,
lastUsed]` (least recently used), `[partition, accessCount, lastUsed]` (least frequently
used), `[partition, size]` and `[partition, metadata.md5]`. The first four are what
`UsageSource.candidates` reads: the objects to evict first are an index scan, with no
listing.

**The digest index** (`byMd5`, schema version 3) answers "which objects have this digest":
`ComposedBackend.withMd5(md5)`. It is an index over a key path *into* the record's metadata
(`metadata.md5`), not a field of its own, so nothing about how a record is written changed:
a record is in the index when its metadata has the key `md5MetadataKey` (`md5`), whichever
way it got there (a write, `patchMetadata`, `updateMetadata`, a copy, a repair from a
snapshot), and leaves it when the key goes. The value is the caller's: base64 of the raw
16 bytes, as Cloud Storage reports it; nothing here computes it or checks it against the
bytes. An object written without it is not in the index. Opening a database made at version
2 creates the index, and the database fills it from the records it holds (a test builds a
version 2 database by hand, and the fixture files made by earlier builds open and answer).
A key path into a map inside a compound key path works on all three engines (`sembast` in
memory, `idb_sqflite` and Chrome's IndexedDB), and a record that lacks the key is not in the
index on any of them; each is tested.

What it costs, measured on a Mac over SQLite (`tool/bench_md5_index.dart`, entries of 1 KB
each written with its digest, runs taken at the commit before and at this one):

| | Before | With the index |
| --- | --- | --- |
| A write alone, 5,000 entries (p50) | 4.05 to 4.56 ms | 3.80 to 4.29 ms |
| A burst of 50 writes begun together | 36.8 to 42.7 ms | 39.6 to 49.2 ms (once 94.7) |
| Filling 5,000 entries, 50 at a time | 4.0 to 4.1 s | 4.3 to 5.0 s |
| `withMd5`, a digest that is there (p50) | no index: a listing of every record, 28.7 ms at 5,000 and 144 ms at 20,000 | 0.09 to 0.15 ms at 5,000; 0.10 to 0.21 ms at 20,000 |
| `withMd5`, a digest that is not (p50) | the same listing | 0.09 to 0.14 ms at 5,000; 0.09 to 0.14 ms at 20,000 |

A write alone costs the same; bursts and bulk fills cost about 5 to 15% more, for the one
index row each record adds. The lookup stays flat as the partition grows, where the listing
it replaces grows with it.

## 2. The problem

Two stores, and no transaction that covers both. Whatever order the two writes are made in,
a crash between them leaves them disagreeing:

- bytes at the key first, then the record: a crash leaves **a file with no record**, and an
  overwrite leaves **a record that describes the bytes before them**;
- the record first, then the bytes: a crash leaves **a record with no file**.

The usual repair is to compare: list the files, read the records, fix the differences. The
first version of this package did that, at open when the database was new and every hour.
It does not work as the way to *keep* them in sync, for two reasons that were measured, not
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
the two stores are kept in sync by construction. Even that one job cannot trust a listing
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
3. **Settle.** The file is made to match the record **as it is now**: read the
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
staged and nothing is owed. `test/support/in_sync.dart` is that sentence as code, and the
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

### Two kinds of note

The database keeps two kinds of note, for two different questions. Both are written in the
transaction of the change they are about, which is what makes them exact: the change and
its note are committed together or not at all.

| | A journal note (`operations`) | A change note (`changed`) |
| --- | --- | --- |
| Says | "the file at this key (or under this prefix) may not match its record yet" | "the cache changed this key (or prefix) after the repair became pending" |
| Written | by every change of bytes: a write, a delete, a prefix delete | by every change the cache makes while the partition's repair is pending, and, at the mark, for every journal note still owed |
| Read by | `recover` at the open (and the timed pass): it settles each key | the repair's walk: it leaves each noted key alone |
| Cleared | once the file matches the record, a second later and many at once | all at once, in the repair's last transaction |
| Normally | nearly always empty | empty: there is no repair |
| Guarantees | after any kill, every record has its file and every file its record, once the open has finished | the walk never trusts a listing older than a change to a key, so it corrects only what the outside world changed |

The first is what keeps the files and the records in sync; the second is what lets the
repair repair the outside world's damage without undoing the cache's own work.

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
| `write`, `writeStream` | the bytes, summed as they pass (CRC-32) | record (naming them, with their checksum) + total + note | rename over the key |
| `importFile` | the file: by rename when `move` and the same volume, else a copy. **Not summed**: the bytes do not pass through here | the same, with no checksum | rename over the key. If the commit fails and the file was moved in, it is **given back** (`returnStaged`): it may be the only copy |
| `copy` | a copy of the source's bytes, summed as they pass; the source, read whole, is checked, and a damaged one is not copied | the same, with the source's content type and metadata, and none of its use (the source is found by a lookup, so one whose record is not back yet is copied) | rename over the key |
| `delete` | nothing | remove the record + total + note. **The note is written even with no record**: a file may be at the key with none (put there from outside, or one whose record a repair has not brought back yet), and after a delete nothing is at the key | delete the file |
| `deletePrefix` | nothing | remove the records under the prefix + total + one note, written even with none, as for `delete` | delete the files under the prefix that have no record (the records are read again after the files are listed, so a write that landed meanwhile keeps its file) |
| `updateMetadata`, `patchMetadata` | nothing | the record only (while a repair is pending, a lookup first, which brings back a record that is not back yet) | nothing: no bytes change, no note |
| `read`, `readStream`, `readRange`, `materialize` | nothing | none (a use is noted afterwards, throttled, never failing the read). `read` and `readStream` read the object whole and **check it against its checksum**, once an object a session (below) | nothing |

A key is validated before anything is staged, so a refused key leaves nothing behind. A
commit that fails discards the staged bytes: no record names them.

### Writes and reads in groups

A commit is one transaction, and its cost is mostly fixed: the begin and the commit (a
flush of the disk), the partition's total, the repair row. So **the record writes and
removals that arrive while one is being committed wait for it, and then go together in
one transaction** (group commit, as ext4's journal and RocksDB do). One that arrives with
nothing in hand is committed at once, so a write alone waits for nothing. Inside the
group, each write reads the record it replaces after the writes before it, so two writes
of one key come out as one after the other; each total is written once. If the shared
transaction fails, each write is committed again alone, so only one that fails alone
fails. Reads of one record that arrive together share a transaction the same way.
(`Grouped`, in `lib/src/grouped.dart`, does all three.)

**The notes of use are grouped too.** A read notes its use afterwards, in a write of its own,
and a screen of images read for the first time (none noted in the last use window) made one
write transaction for each, which a read made meanwhile had to wait behind: about 1.9 ms
for each key. The notes that arrive while one is being committed now go together in one
transaction; a key noted twice in a group is counted twice, in order, and one with no
record is skipped. Measured on a Mac over SQLite, 5,000 entries (`tool/bench_batching.dart`,
two runs of each, a burst of first reads of distinct keys begun together), the wait of a
read made as the burst returns, and the time until the database is quiet:

| Keys read | A read after them waited | Quiet after | Now: waits | Now: quiet after |
| --- | --- | --- | --- | --- |
| 10 | 13 to 19 ms | 15 to 20 ms | 1.5 to 1.7 ms | 4.9 to 5.9 ms |
| 30 | 50 to 53 ms | 51 to 54 ms | 1.6 to 2.0 ms | 9.7 to 10.1 ms |
| 100 | 190 to 195 ms | 191 to 196 ms | 1.5 to 1.7 ms | 19.9 to 21.0 ms |

**Deletes are grouped when they are issued together, not when each waits for the one
before.** A delete is a journaled write, so deletes that are in flight together are
committed together, as writes are; a loop that awaits each one before the next never gives
the group a second member. 200 deletes of 1 KB files, the same run
(`tool/bench_batching.dart`): one after another 385 to 530 ms; all at once 48 to 54 ms; a
window of 8 at a time 160 to 220 ms; 32 at a time 79 to 277 ms. The cost of a group is
mostly its commit (about 8 ms), so the fewer groups the better: whoever removes many
objects should start them together (in chunks of a few hundred, to bound what is in
flight), not in a window of a few.

**The settles of a burst are grouped the same way** (edge case E40). Every file operation
runs through one queue, one at a time (a settle, a delete's file, the checks for a file
that is lost or damaged), so a write that arrived while a burst was settling waited for
all of it. The settles that wait in the queue are now **one entry**: the keys that asked
before its turn came are settled together, sixteen at a time, each caller released when
its own key is done, and a key asked for twice is settled once. It is safe because a settle
makes the file what the record is *now* (E9), so one that runs a little earlier than its
place in the queue changes nothing; a prefix delete and the checks stay entries of their
own, which wait for the group to end. A key that fails fails its callers only, its note
stays owed and the next read does it again (E5). Measured on a Mac over SQLite
(`tool/bench_burst_latency.dart`, three runs of each, the old and the new taking turns),
the time until a write is acknowledged, and so readable:

| | Before | Grouped |
| --- | --- | --- |
| A write alone | 6.4 to 6.9 ms | 6.2 to 6.8 ms |
| The last of 10 begun together | 34 to 36 ms | 17 to 21 ms |
| The last of 20 | 52 to 66 ms | 23 to 26 ms |
| The last of 50, and the median of them | 126 to 138 ms, 80 to 85 ms | 51 to 53 ms, 42 to 44 ms |
| A write begun 20 ms into a burst of 50 | 94 to 102 ms | 29 to 31 ms |

Not measured: a phone's flash, and Windows, where renames that overlap may behave differently.

Two changes in our fork of `idb_sqflite` cut what each transaction costs: the database's
version is looked at once a transaction, not once for each object store it uses (a
write uses four), and a record's index rows go in one batch, not one batch an index.

What a write costs, measured over SQLite on a Mac (`tool/bench_write_path.dart`, three
runs of each, the old and the new taking turns):

| | Before | After |
| --- | --- | --- |
| Calls to SQLite, a write alone | 21 | 15 |
| Calls to SQLite, a write in a burst of 50 | 21 | 9.3 |
| A burst of 50 writes of 1 KB begun together, all of it (p50) | 230 to 253 ms | 155 to 166 ms |
| Each write of that burst (p50) | 168 to 197 ms | 93 to 97 ms |
| A write of 1 KB, or 100 KB, alone (p50) | 6 to 8 ms | the same |
| A write of 1 MB, alone (p50) | 6.3 to 8.3 ms | 7.5 to 9.0 ms: the checksum, about 1.1 ms a MB |

### The checksum

A write sums its bytes (CRC-32, the one zip and gzip use; `Checksum`, pure Dart, about
900 MB/s here and 1.2 GB/s compiled to JavaScript) as they are staged, and the record
keeps the sum. **A whole read is checked against it**: `read`, `readStream`, and the
source of a `copy`. Bytes that are not the record's are what nothing else finds: a file
torn by a power cut, or changed from outside to other bytes, even of the same size (a
repair compares sizes only). The read throws `CorruptedFileError`, the file and the
record go (the file first: a crash between leaves a record with no file, which the next
read drops, never damaged bytes a repair would take for an object), and `onLost` is told.
A stream read finds it at its end, after the bytes.

- **Once an object a session.** Damage happens while nothing is looking (a power cut shows
  only after a restart), so an object is checked at its first whole read since the backend
  opened, and the bytes this backend wrote count as checked. Later reads cost what they did
  before. A change from outside after that first read is found at the next session.
  `checkEveryRead` checks every whole read instead (about 0.9 ms a MB).
- **Without reading the record.** The backend keeps the checksum of the keys it wrote or
  looked up lately (4,096), so the check reads nothing more; for any other key it reads the
  record, with the other reads of that moment.
- **Never on a hint alone.** What the backend knows may be stale, so a read that disagrees
  is looked at again, in turn with the backend's file operations, before anything goes: the
  record read afresh, a rename on its way left alone, the file summed again (edge case E36).
- **An import is given its sum, or has none.** Its bytes do not pass through to be summed (a
  move is a rename), and reading a moved-in video again would cost a whole read. A caller that
  has read them already (to hash them, say) gives the CRC-32 under `crc32MetadataKey`, and the
  record keeps it. **It is not trusted:** this backend did not sum those bytes, so the first
  whole read of the object in a session checks them like any other, in the session of the
  import too (a write's bytes, which it did sum, count as checked at once). A value that is
  wrong costs the object, so it is the caller's to get right; one that is not a CRC-32 is
  refused before anything is staged. The key is never kept among the metadata, and `write`,
  `copy`, `updateMetadata` and `patchMetadata` ignore it. An import given none has none, and a
  read of it is not checked.
- **Not checked:** `readRange` and `materialize` (a part, or a path handed over). A record a repair makes takes the
  checksum from the snapshot only for the same write, the same size and time (edge case
  E37); otherwise it has none, and its reads are not checked.
- **What it costs:** a write sums 1 MB in about 1.1 ms, a slice of 256 KB at a time so that
  no frame waits for it; a check is the same, once an object a session.

### Durability

- Staged bytes are flushed (`fsync`) before the commit, and so is the staged folder, so a
  committed record never names bytes, or a name, that are only in a write cache.
- **A promotion flushes the folder it renames into**, and a folder made for a key is flushed
  in its parent (the fork's `FileSystemOs.syncFolder` and `createFolder`, PR #35). The
  flushes run on a helper isolate, not the caller's (a blocking call, a frame's time on the
  UI isolate), and the writes that ask for one folder at the same moment share a flush;
  one that asks while a flush of the folder is under way waits for the next, which begins
  after it asked (the fork's `FolderFlusher`, PR #37). `dart:io`
  cannot flush a folder (`File.open` refuses one), so the folder is opened read only and
  synced through `dart:ffi`: an `fsync` on Linux and Android, and `F_BARRIERFSYNC` on macOS
  and iOS, where an `fsync` lets the drive write later data before earlier data. Windows
  needs neither: its rename (`MoveFileExW` with `MOVEFILE_WRITE_THROUGH`, what `dart:io`
  calls) returns once it is on the disk. Measured on macOS, a file flush and a rename take
  0.24 ms; with an `fsync` of both folders 0.27 ms; with the barrier 1.36 ms; with
  `F_FULLFSYNC` 10.8 ms (`tool/bench_folder_sync.dart`).
- **On Windows the rename replaces the key in one step** (the fork's PR #34). cellar's
  `renameOver` deleted the old file first, so that it could go while open, and left a
  moment with no file at the key; it now tries `File.rename` first, an atomic replace, and
  falls back to the delete only when that is refused (the old file held open).
- The commit is the database's: SQLite's journal, IndexedDB's transaction. This package
  changes no durability setting.
- **A browser's OPFS has no flush**, and its `move()` is not promised to be atomic. So
  `recover` never discards staged bytes on sight, in case a power cut undid a promotion
  whose note was already cleared (as it could before the folders were flushed): for any
  staged bytes with no note it asks the records (`keysNamingStaged`, one walk of the
  partition's records, made only when such bytes exist), and settles the key of any that
  a record names. A test builds exactly that state.

## 4. Recovery at open

```
recover(olderThan):
  for each note of this partition (older than olderThan), oldest first:
      settle its key, or its prefix
  clear those notes
  for each staged object left (older than olderThan, and not one this backend is committing):
      if a record names it:              settle that record's key   (the power cut above)
      else, if this backend is staging
            nothing at this moment:      discard it                 (a write that never committed)
```

A staging's bytes are on the disk before its id is known, so while this backend is in the
middle of one, nothing unnamed is thrown away; the next look does it (edge case E33). Another
tab knows a staging under way only by its age, which is why the grace is there.

Its cost is the work that was interrupted, not the size of the cache: measured, 2.5 ms with
nothing owed and 38 ms with 100 notes owed, over 2,000 objects. The one part that grows
with the partition is `keysNamingStaged`, and it runs only when staged bytes were left with
no note.

`reconcile` (which cellar's lifecycle calls before each timed pass) runs the same `recover`
with a grace of a minute, for what a process that died elsewhere (another tab) left owed.
A staging of another tab that takes longer than that grace (a stream that stalls) can be
taken for a leftover. Its write then fails with a `WriteError` whose cause is
`StagedBytesLost`, and nothing is left at the key, instead of being acknowledged with the
previous bytes there (edge case E35).

After `recover`, `open` takes up a repair that is pending (section 6), or, when there is
none, looks at the sixteen oldest records before it returns, and sweeps the whole partition
(section 6) in the background (`checked`).

## 5. What the journal cannot know

The journal covers every change the cache makes. It cannot see changes made from outside:

- **A file removed from outside** (the OS clearing a cache folder, a user, a cleaner).
  Three things look for one, each cheap, at the open and at every timed pass (cellar's
  lifecycle, hourly by default), while the application is in use: a phone gives an
  application no time in the background, so nothing here runs on a schedule:
  - **Every read.** A read that finds no file for a record drops the record, tells
    `onLost`, and throws `FileNotFoundError`, so the cache stops offering what it does not
    have. Every object that is used is checked by its use.
  - **The sixteen oldest records.** A purge of a cache folder takes everything, or the
    oldest first (Android trims an app's cache oldest first), so sixteen of the oldest
    tell at once. If one is gone, the partition is repaired: a purge rarely takes one file,
    and the walk is what finds the rest.
  - **The sweep.** Files removed here and there (a cleaner, a user, a partial trim) are
    what no sample of the oldest would see: in a partition of thousands, a sample of
    sixteen almost never would. So the partition is **repaired as routine, all of it, at
    every open** (the owner's decision, 2026-11-29), in the background with `repairPause`
    between its pages, while the backend is used; and at a timed pass when the last sweep
    finished more than `sweepEvery` ago (a day by default), for an application left open
    for days. One the application closed in the middle of goes on from where it stopped.
    It is the repair of section 6, with its exact rules, its cursor in the database and its
    listing in key order, so a sweep finds every difference there is, not a sample. **Its
    cost is a listing of every file, however recently the last sweep ran** (the listing is
    what costs, and it is the same whether anything changed or not): measured on a Mac for
    50,000 files, 5.6 s laid out a folder a file (`i<fileId>/<md5>`, 50,001 folders read)
    and 0.9 s in one folder (`i<fileId>.<md5>`) (`tool/bench_key_layout.dart`; the table
    in section 6, *What the key layout costs*).

  The open looks too, because the OS clears caches while the application is closed, and
  the lifecycle's first timed pass comes an hour after the open, which a short session
  never reaches.
- **A file put at a key from outside** is not an object (a lookup does not find it), and is
  only found by a repair, which gives it a record. A delete of its key removes it (section 3).
- **A file changed from outside to other bytes of another size** is found by a repair, which
  takes the file's size and time. One of the same size is not found at all: nothing reads
  the bytes. The application's own verification (a digest checked on read) is what catches
  that.
- **The database lost or replaced.** Every file is then without a record. That is what a
  repair is for.

## 6. Repair

![A repair walks the files and the records once in key order, a page at a time, leaves alone what the cache changed meanwhile, and writes down how far it got](images/a-repair-in-key-order.svg)

**When it runs.** Two kinds, one walk:

- **A repair after a loss** (recovery), when a partition's records may not match its
  files: the database is new (first install, where it finds nothing), it was lost or set
  aside and made again (section 8), its consistency check failed, or the looks for files
  removed from outside found a purge (section 5). It runs whole, in the background, from
  the open; while it is unfinished, lookups adopt files whose records are not back yet,
  and the snapshot is not written.
- **A sweep**, the routine one (section 5): at every open, and at a timed pass a day after
  the last, only on a partition in sync (`startSweep`), all of it, in the background. A
  mark during a sweep makes it a repair after a loss. A sweep that finds a file of another
  size than its record's summed bytes takes it for damage (edge case E38): the record goes
  with a note, and the backend deletes the file through the journal. A record whose bytes
  were never summed (an import) takes the file's size, as before there was a checksum.

Whether one is pending is a row of the database (`repairs`): a partition with no row is
pending from the start, which is exactly what a new database looks like, so nothing has to
remember to ask for it. `markRepairNeeded` marks a partition again. `repair` on a
partition that is in sync leaves it as it is.

**What it does.** It is a repair, not a reload: it reads the partition's files and its
records **once, both in the order of their keys**, compares them key by key, and changes
only what differs.

- a file with no record gets one: its key, size and time from the file, and its content
  type, caller metadata and use counts from the latest snapshot if the snapshot has that
  key at that size;
- a record with no file is dropped;
- a record whose size is not its file's takes the file's size and time;
- a file and a record that agree need nothing.

A partition that is in sync costs one listing and one read of its records, and writes
nothing. After a lost database every file is without a record, so every record is made.

### Changes the cache makes while it walks

The walk reads the files in key order as it goes (`listInOrder`, folder by folder), and
the walk of a large partition takes seconds or minutes, while the application
goes on writing and deleting; the journal settles a change and clears its note in about a
second. So when the walk reaches a key, what the listing said of it may describe a file the
cache has since replaced or deleted. Two cases, each now a test:

- a file deleted after the listing (the application deleted it, or evicted it) looks like
  a file with no record, and would be **given a record for bytes that are gone**;
- a record whose bytes landed after the listing looks like a record whose file is gone, and
  would be **dropped, leaving its file with no record**.

The first version guarded against the second with a grace period on when a record was
committed, which depends on the clock and on a write settling within the minute, and
against the first not at all. The rule now:

1. **While a partition's repair is pending, the database notes every key the cache
   changes** (`changed`, written in the transaction of the change itself; a prefix goes in
   the partition's row). The notes are dropped in the repair's last transaction, and
   nothing is noted once it is done.
2. **Marking a partition notes the keys of the file operations still owed**, whose files
   may change after the listing.
3. **The listing is from after the mark.** The repair listens to its listing only once it
   has taken the repair, and a mark after that stops it at its next page; `ComposedBackend`
   lists when the listing is listened to.
4. **The repair leaves alone every noted key, and every key with a file operation owed.**

So for a key that is not noted, nothing but the outside world has changed its file or its
record since before the listing was taken: what the listing says of the file is still
true, and the repair's decision is exact. A noted key needs nothing from the repair,
because the journal has kept its file and its record in sync. **No clock and no grace
period decide anything.** A test commits a record, moves the clock on by an hour, and lands
its file after the listing: the record is kept.

### Operations on a key whose record is not back yet

While a lost database is repaired, an object can be on the device with no record yet. Every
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
stays deleted. What is incomplete until the repair finishes is only the partition's total,
which counts the records that are back so far, and `list`, which shows those.

### One runner at a time

`ComposedBackend` runs a partition's repair holding a **`RepairLock`** named for the
database and the partition (`cellar_idb:<database>:<partition>`), from the start of a run
to its end, with no timer. **It restricts one thing: who runs the walk of that
partition.** Reads, writes, deletes, lookups and evictions are not affected, in any tab;
the only waiting a repair causes is for the page in hand.

**Each implementation is a lock the platform releases when its holder goes away**, so it
cannot be left held:

| | Shared by | Released when |
| --- | --- | --- |
| `InProcessRepairLock` (the default outside a browser) | one process (a phone; a desktop application that runs once) | the body ends; the process ends |
| `FileRepairLock(directory)` | the processes of a desktop application that may run twice over one folder | the body ends; the operating system, when the process ends however it ends (a test kills the holder with `SIGKILL` and takes the lock at once) |
| `WebLocksRepairLock` (the default in a browser) | every tab and worker of the origin (`navigator.locks`) | the body ends; the browser, when the tab is closed or discarded |

A body ends when its backend is disposed: the run stops at its next page. The one way a
lock is held long is a holder alive and not running: a tab the browser has frozen keeps
its lock until it is thawed or discarded. Another tab then does not repair the partition
meanwhile, and its lookups find objects whose records are not back yet by looking for
their files, as they do during any repair.

**What depends on the lock, and what does not.** It is load-bearing for one guarantee:
**the work is not done twice**. A second runner that asks **waits**, and when it gets the
lock finds the work done, or takes up what is left; so a partition is listed and compared
once, and the counts are those of one walk. Waiting, not giving up, is what makes sure a
repair that was asked for is run: a runner that gave up the moment another held the lock
missed a repair marked just as the other let go (found by a scenario seed). **No record and
no file depends on the lock.** Each page is its own transaction that checks the repair is
still its own (the same generation, not finished) and leaves alone what the cache changed,
so two runners at once, should a lock ever fail, would each be right, and the second would
stop at its first page after the first finished (a test runs two at once).

- **In one store**, a second call gets the run in hand.
- A runner whose repair was **marked again** (a new generation) stops at its next page
  without writing; its backend begins again with a new listing.
- A sweep step lets go of the lock after its pages, and takes it again at the next look.

### Built for being interrupted

- **In pages.** A page is one transaction that writes at most 50 records, or looks at 1,000
  keys with nothing to write. Anything else that wants the database waits for the page in
  hand and no longer.
- **It writes down how far it got**, in the transaction of each page: the last key dealt
  with. An application that is closed in the middle goes on **after that key** at the next
  open; it does not start again. A test kills the process during a repair of 40,000 files
  and checks that the second run begins past where the first stopped. An application that
  is open for a few seconds at a time still finishes it, over a few sessions.
- **It runs in the background.** `ComposedBackend.open` starts it and returns; `repaired`
  completes when it is done.

### What it costs

Measured over 50,000 real files of 1 KiB, SQLite on this Mac, with nothing else running
(`tool/bench_repair_cost.dart`):

| | The repair | Listing the files, within it |
| --- | --- | --- |
| A lost database: every record made | 12.1 s | 2.0 to 2.5 s |
| A partition in sync: nothing to change | 3.0 s | 2.0 to 2.5 s; the database's part is 0.2 to 0.3 s |
| 1%, 10%, 50% of the records missing: records made (the database's part) | 0.40 s, 1.38 s, 5.97 s | |
| 1%, 10%, 50% of the files gone: records dropped | 0.53 s, 1.32 s, 4.65 s | |
| 1%, 10%, 50% of the sizes changed: records corrected | 0.57 s, 2.04 s, 7.81 s | |

So a repair is **one walk** (about 0.2 s of database for 50,000 records, and about 2 s to
list the files) **plus 0.2 to 0.3 ms for each record it puts right**, whatever the
difference: a record made (0.23 ms, a row and its four index entries), dropped (0.18 ms),
or corrected (0.30 ms, a read and a rewrite of the row and its indexes). It grows with the
number of files and with what there is to put right, and with nothing else. After a lost
database it is mostly the database (80%: each record made with its four index entries, and
a flush of the disk for each page). For a partition that needs nothing it is mostly the
listing (90%).

With a client using the database as fast as it can meanwhile, a lost database of 100,000
files took 28 s and one of 500,000 took 166 s, in the background. A partition of this
application holds far fewer: a gigabyte of files of 100 KB to 1 MB is 1,000 to 10,000 of
them, a repair of 0.3 to 3 s here.

**Energy.** A repair after a loss is the figures above, once per loss; a pause between
pages (`repairPause`) spreads it and does not reduce it. Pages smaller than 50 would cost
more, since each is a flush of the disk. The sweep is a partition in sync walked at every
open (5.6 s for 50,000 objects a folder each here, 0.9 s in one folder; nearly all of it the
listing), in the background; `checkOnOpen: false` leaves it to the timed passes, a day apart.

### Why a page is 50 writes

Measured at 50,000 records, SQLite on a Mac. "Alone" is the repair with nothing else using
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
the disk at its commit), and each record about 0.2 ms on top. Below 50 the repair slows
fast (a page of one is 92 s for what 50 does in 14 s) and so does the energy it takes,
since each page is a flush of the disk; above 50 it is barely faster and a lookup waits for
the page in hand. At 50, a lookup waits less than one frame.

### The listing, in key order

The walk reads the files with `DataStore.listInOrder(after:)` (the fork's PR #36): a
folder at a time, each folder's entries sorted with a folder sorting as `name/` (so the
keys come out in the order of strings, the database's order), folders that lie wholly
before `after` skipped without being read. A run that is resumed lists only what is left;
and a folder that is removed while the walk is in it (a sign-out) is empty, not an error
(found by a scenario seed).

**What it holds.** A folder is read whole before it is walked (its names must be sorted),
and stays held while the walk is inside it. With the application's keys, a folder a file
(`i<fileId>/<md5>`), the partition's own folder holds one name a file, held for the whole
walk; each file's folder, one name, is read as the walk reaches it. Measured with the
fork's `listInOrder` over 50,000 such files: the 50,000 names held and sorted grow the
process by 13 MB on their own. The walk as first written held more: the listing's 50,000
entities, each with its whole path, and a sort that made a string at each of some 800,000
comparisons; the process grew 53 to 58 MB at its peak. It now keeps the names only and
compares without making anything (PR #36): 37 MB at the peak, the names and the heap's
high-water mark from 50,000 folders read, which the VM collects as it goes. (The first
figure given here, 14 MB, came from `tool/bench_listing_memory.dart`'s imitation of the
walk, not from the walk.) The keys stay unsharded (the owner's decision, 2026-11-29).

### What the key layout costs

The application chooses its keys. `tool/bench_key_layout.dart` compares the two it
considered, a folder a file (`i<id>/<hash>`) and one name a file (`i<id>.<hash>`), through a
`ComposedBackend` on SQLite and real files: on a Mac, files of 1 KiB, the OS's cache warm.
Each cell is a folder a file, then one name. Milliseconds are medians of 50 to 300
operations; at 5,000 files a cell is the range over four runs, at the others one run.

| Files in the partition | 5,000 | 20,000 | 50,000 |
| --- | --- | --- | --- |
| The sweep at an open, a partition in sync | 0.5 to 0.7 s / 0.09 to 0.11 s | 2.0 s / 0.34 s | 5.6 s / 0.9 s |
| The walk in key order alone (`listInOrder`) | 0.4 to 0.8 s / 0.06 to 0.15 s | 1.8 to 2.8 s / 0.26 to 0.31 s | 5.7 to 6.1 s / 0.6 s |
| The same, resumed after the first 90% | 0.05 to 0.07 s / 0.02 to 0.11 s | 0.2 s / 0.07 to 0.11 s | 0.7 to 1.0 s / 0.2 s |
| The first open, no database: every record made | 2.0 to 2.8 s / 0.9 to 1.4 s | 6.9 s / 3.7 s | 16.8 s / 9.3 s |
| A write of a new id | 5.3 to 6.4 ms / 3.9 to 5.5 ms | 5.4 ms / 4.7 ms | 6.4 ms / 4.7 ms |
| A write of a changed hash, with the listing of the id's entries and the delete of the old | 7.2 to 8.2 ms / 6.6 to 8.9 ms | 7.2 ms / 7.1 ms | 7.4 ms / 8.0 ms |
| A look at an entry (`head`), a listing of one id's entries | 0.1 ms / 0.1 ms | 0.1 ms / 0.1 ms | 0.1 ms / 0.1 ms |
| A delete | 1.2 to 1.9 ms / 1.1 to 1.7 ms | 1.2 ms / 1.4 ms | 1.3 ms / 1.4 ms |
| A remove of an id: list its entries, delete each | 1.6 to 1.9 ms / 1.3 to 1.8 ms | 1.3 ms / 1.5 ms | 3.0 ms / 1.3 ms |
| `deletePrefix` of an id: its folder, or the names that begin `i<id>.` | 2.4 to 2.9 ms / 8.2 to 10.8 ms | 5.7 ms / 32 ms | 12 ms / 76 ms |

- **The walk, and so the sweep and the first open, is about ten times faster with one name
  a file** at 50,000 files: a folder a file reads 50,001 folders, one name reads one.
- **A write of a new id is 0.7 to 2.4 ms faster** (in each of the six runs): a new folder is
  made, and its parent flushed, before the file is promoted into it.
- **Everything the database answers is the same**: the look, the listing of one id's
  entries (a range of the primary key, 0.1 ms at every size and in both layouts), the
  delete, and the tidy-up after a changed hash. The folder buys nothing there.
- **A remove of an id costs one delete**, 1.3 to 1.9 ms, at every size and in both layouts
  (the listing of its entries is a range of keys, 0.1 ms): each delete is a transaction
  that is flushed to the disk. One run of a folder a file at 50,000 had 3.0 ms.
- **`deletePrefix` takes a whole folder.** With a prefix that ends in `/` the files under
  it go at once and the folder goes with them (100 calls took the folders from 5,101 to
  5,001), so it also tidies what a delete leaves. A prefix that does not end in `/`
  (`i<id>.`) is a scan of the partition's folder for the names that begin with it, which
  grows with the partition: 8 to 11 ms at 5,000 files, 76 ms at 50,000. With one name a
  file, remove an id by listing its entries and deleting each.
- **A delete leaves its folder.** `delete` removes a file, not the folder it was in, so a
  partition keyed a folder a file collects an empty folder for every file ever deleted or
  evicted (5,101 folders before 100 deletes and 5,101 after), and every walk reads them. A
  flat partition has none. How fast this grows over a long run was not measured.
- **Not measured:** a phone, Windows, ext4 or f2fs (where a folder takes at least a block;
  `du` shows no difference on this Mac), a cold cache (a start after a reboot reads the files
  from the disk).
- **The walk in a folder-a-file partition is slower than `DataStore.list`**, which the repair
  used before `listInOrder` (about 2.5 s for 50,000 files in `bench_repair_cost`, whose
  tables above list with `list`): `listInOrder` reads one folder at a time so as to hold
  less. In one folder it takes 0.6 s.

## 7. The snapshot

The bytes say an object's key, size and time. They do not say its content type, the
caller's metadata or how often it was used. `MetadataSnapshotter` writes every record to
one gzipped file (one JSON object a line, in key order, written to a temp and renamed, so
what is on disk is always a whole one), at most hourly and when the application asks.
Measured: 54 KiB for 2,000 records, 537 KiB for 20,000. It is JSON so that it does not
depend on the database's own format.

A repair takes from it what the bytes do not say, for a file of the same size. It is
**not written while a repair is unfinished**: a database that was just made is empty, and
a snapshot of it would replace the one the repair restores from. Native only for now; the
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
   the newest kept for 30 days) and a new database is made, which the backends repair.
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
   none is negative, a sample decodes). A failure marks every partition for a repair,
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
| A write through the backend (stage with its flushes, commit, promote with its flushes) | 6 to 8 ms for 1 KB with the folders flushed (`F_BARRIERFSYNC` here); 2.4 ms before they were, against 2.0 ms for bytes at the key and then a record, with no journal |
| A burst of 50 writes of 1 KB begun together | the last acknowledged at 51 to 53 ms, the median at 42 to 44 (group commit, and the settles grouped: 126 to 138 ms and 80 to 85 with the commits grouped only, 230 to 253 ms for all of them with neither) |
| A read | 0.16 ms |
| `head` | 0.09 ms |
| A delete | 1.4 ms |
| An open, nothing owed | 2.5 ms |
| An open, 100 operations owed | 38 ms |
| The next five to evict, at 1,000,000 records | 0.4 to 0.8 ms (with our fork of `idb_sqflite`; 0.4 to 2.2 s with 1.5.3) |
| A repair of 50,000 files with no records, nothing else running | 12.1 s, of which 2 to 2.5 s listing the files |
| A repair of 50,000 / 100,000 / 500,000 files with no records, the database in use meanwhile | 15 s / 28 s / 166 s, in the background |
| A lookup made during that repair | p50 12 to 15 ms, p95 17 to 22 ms |
| A repair of 50,000 files with nothing to change | 3.0 s, of which 0.2 to 0.3 s the database |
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
| A write through the backend (the commit, the settle's read of the record, its share of the batched clear) | 15 (21 before our `idb_sqflite` fork looked at the version once a transaction and put a record's index rows in one batch) |
| A write in a burst of 50, which share their commits | 9.3 |
| A lookup (`head`) | 4 |
| A read | none; the use it notes is one small transaction, at most once a minute for an object |
| A delete | 26 |
| A repair, for each record made | 7.3 |
| A repair, for each record already in sync | 0.014 |

Most of a write's calls are `idb_sqflite`'s translation of one IndexedDB transaction into
SQL: the begin and the commit, a look at the database's version, a read and a write of
the record, its index rows, the total and the note; and the settle's read of the record,
which must be fresh (edge case E9). They are cheap here; on a phone they are the figure
to measure first.

## 10. Limits, and what is not done

- **A phone was not measured.** With `sqflite` on **iOS and Android alike**, each call to
  the database (each statement `idb_sqflite` issues, and the `BEGIN` and `COMMIT` of each
  transaction) is a round trip over the plugin's platform channel to the platform's own
  thread; a commit was about 10 ms on an Android emulator against about 1.7 ms here.
  Section 9 counts the calls of each operation. A repair there will be several times slower
  than the figures above, which is why it is in the background, resumable, and not needed
  for a lookup to succeed. The factory is the application's to pass: `sqflite_common_ffi`
  also runs on iOS and Android (SQLite through `dart:ffi`, each call a message to a
  background isolate, no platform channel), and is the one to measure against it.
- **The folder flushes, the Windows rename and the ordered listing are in our fork of
  cellar** (pull requests #32 to #37, merged into its `novus` branch, which this
  package's pin names by commit). Nothing has been offered to the cellar maintainer, so
  they are ours to keep up with upstream.
- **In a browser, OPFS's `move()` is not promised to be atomic**, and has no flush; the
  journal is what keeps a key right after a crash.
- **The partition's folder's names are in memory during a walk** (section 6): 50,000 names
  grow the process by 13 MB, and the walk peaks at about 37 MB with what it reads on the
  way. The keys stay unsharded (the owner's decision).
- **A folder a file makes the sweep slow, and leaves folders behind.** Keys such as
  `i<fileId>/<md5>` put each file in a folder of its own, so a sweep reads 50,001 folders for
  50,000 files: 5.6 s here, against 0.9 s for the same files in one folder
  (`i<fileId>.<md5>`), and `delete` removes a file and not its folder (section 6, *What the
  key layout costs*). The key layout is the application's; the one this was built for uses
  one name a file.
- **Two backends over one store** (two tabs) need the caller to serialize operations on one
  key. The app this was built for does, with Web Locks.
- **The checksum does not see everything** (section 3): `readRange` and `materialize` are
  not checked, nor an import, nor a record a repair made without the snapshot of the same
  write; a change from outside after an object's first whole read of a session is found at
  the next. Which of the application's reads are whole matters: an image shown from a path
  (`materialize`) is not checked.
- **The `idb_sqflite` changes are in our fork** (novusinc/idb_sqflite #1 to #3, merged),
  which this package pins by commit: with them a write makes 15 calls to sqflite, not 21.
  Nothing has been offered to its maintainer, so they are ours to keep up with upstream.
- **Another tab knows a staging under way only by its age.** One that takes longer than
  the grace (a minute, or `staleAfter`) can be taken for a leftover, and its write fails
  (edge case E35) rather than being acknowledged. Whether each platform's file locks
  narrow this further (a browser, or Windows, refusing to remove a file a writer holds
  open) was not checked. A staging's owner made known to other tabs (its id naming a
  lock its process holds) would close it; not done.
- **A move across partitions** is a copy and a delete, as in cellar. The database could do
  it as one transaction and one logged rename; it is not written.
- **The snapshot is native only.**
- **Compiled to WebAssembly** (dart2wasm, Dart 3.14), an `await` in the right-hand side of
  `&&` never completed when the left-hand side was false: a lookup that found a record
  hung. The code keeps every such await a statement of its own, with a comment where it
  matters, and the browser tests run both as JavaScript and as WebAssembly, which is how it
  was found.
- **`list` and the totals are incomplete while a repair is pending** (section 6).
- A cap enforced on write may be exceeded while a repair is pending, since the total does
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

**What does a repair trust: the files or the records?**
The files for what bytes say (that the object exists, its size, its time), the records for
everything else, and the snapshot for everything else when the record is gone.

**Why must the repair's listing be in key order?**
So that files and records can be compared in one pass with a page of memory, and so that
"how far it got" is one key. A listing that is not in order is refused with an
`ArgumentError`, not silently mishandled.

**Why is a repair's page 50 writes?**
Section 6 has the table: the wait for anything else is the page in hand, a bigger page is
barely faster, and a smaller one is much slower and takes more energy, since each page is a
flush of the disk.

**What stops a repair and a write from fighting over a key?**
While a repair is pending, every change the cache makes is noted in the database, in the
transaction of the change, and the repair leaves noted keys alone, along with any key the
journal owes an operation for. Its listing is taken after the partition was marked. So the
repair only ever decides about a key nothing but the outside world has touched since
before its listing, and every decision is in a transaction that reads the record again
(section 6). A write goes through the journal as always.

**Why no grace period, and no clock?**
The first version left alone records committed in the minute before the repair began. That
depends on the clock (a clock put back, or a write that settles more than a minute after its
commit because the queue was long or the app was suspended, defeats it), and it did nothing
for a file deleted after the listing, which came back as a record with no file. Noting the
changes is exact and needs neither. No clock is left in the repair: one runner at a time
is a lock the platform releases, not a lease that runs out.

**What if two tabs, or two processes, repair at once?**
They do not: the runner holds the partition's `RepairLock` (section 6), and a second waits
for it, then finds the work done. Should a lock fail, two runners would be wasteful, not
wrong: each page decides from the database as it is, in its own transaction, and the
slower stops at its next page once the other has finished.

**Does it run every hour?**
No. The sweep runs, all of it, at every open, in the background; a timed pass (cellar's
lifecycle, hourly by default) begins one only a day after the last finished, for an
application left open that long, and takes up one a close cut short. A repair after a
loss runs whole, when the looks find files gone in bulk, when the database is new or
failed its check, or to finish one that was cut short.

**Why a whole sweep at every open?**
The owner's decision (2026-11-29): a few pages at each open could take many sessions to
get through a large partition, so a file removed from outside could go unnoticed for a
long time. The cost is a listing of every file at each open, in the background (for 50,000
files on a Mac: 5.6 s a folder a file, 0.9 s one name a file; not measured on a phone): the
listing is the same whether anything changed or not, so sweeping often does not make a sweep
shorter. The database's part is small (0.2 to 0.3 s for 50,000 records in sync).

**Which differences does a repair put right?**
A file with no record (it is given one), a record with no file (it is dropped), and a record
whose size is not its file's (it takes the file's size and time). It compares sizes, not
times: a file's time is what its record was given when it was written, and filesystems keep
times at different precisions. It does not read the bytes, so a file replaced from outside
by other bytes of the same size is not found.

**Can a directory that cellar's `FileSystemBackend` wrote be opened with this backend?**
Nothing stops it, and nothing records which backend wrote a directory. What happens
(tested): the objects stay, untouched and readable, and the partition's records are made
from the files alone (key, size, time), by the repair. The `.meta.json` sidecars the old
backend kept beside each object are not read, so the content types, the caller's metadata
and the use of each object are lost, and **each sidecar is taken for an object of its own**:
listed and counted in the totals (and, by design, evictable like any other). Nothing is deleted. The open
now says so, once, through `onError`, as a `LegacySidecarsFound` (edge case E41). To keep the
metadata, read the directory through `FileSystemBackend` and write it through this backend,
which this package does not do for you; or start in a new directory. The other way round
(a directory this backend wrote, opened with `FileSystemBackend`) is read: the old backend
sees each file as an object with no content type or metadata, and ignores the database. On
the web the two backends keep their bytes in different places (chunk records in IndexedDB,
files in OPFS), so by construction the new one does not see the old one's data at all (not
tested).

**Is anything listed in normal use?**
No. Tests wrap the backend and the data store, count listings, and assert zero across
writes, overwrites, deletes, an eviction pass and a timed pass of a healthy partition.

**How do I know the guarantees hold?**
Each is a test, and each test was checked by breaking the code it guards and watching it
fail (67 mutations; where a test passed with the guarantee broken, as six did at first,
the test was rewritten, or one written, until it did not). Section 12 lists every guard
that is there for an edge case, with its test. The scenarios (`test/support/scenarios.dart`,
run over files and SQLite by `test/scenarios_test.dart` and over OPFS and IndexedDB in
Chrome by `test/platform/web/scenarios_web_test.dart`) run
seeded lives of an application against a model of what may be at each key: one tab or
two, callers writing, reading, copying, deleting and signing out at once, kills at any point
of any operation, sessions cut short in the middle of a repair, files removed from outside
while it runs and while it is closed, the database deleted or corrupted, the snapshot
deleted, files appearing with no record. Every read must return a version the model
allows, and every write's bytes are at its key the moment it is acknowledged; after every
open nothing is owed or staged; after every session that ran its course
every record has its file and every file its record; after every seed and a full repair,
everything is exactly in sync. Writing its model found the delete of section 6 that a
walk undid; running it found the delete of section 3 that left a file put there from
outside, and, under load, the look for lost files that could drop a write's new record
(E32), a staging under way taken for a leftover (E33), a look for a lost file racing
another tab's rename (E34), and a repair lock that gave up instead of waiting; and the
kill test, run again and again, found the journal of section 8. `test/crash_windows_test.dart` makes each kill of section 3
happen with a data store that dies at a chosen step. `test/kill_test.dart` sends a real
`SIGKILL` to a process doing concurrent writes, overwrites and deletes, six times, and
after each asserts the invariant, that every object's bytes are those of the version its
record names, and that every acknowledged operation is exactly what is there. The same
store tests run on sembast, SQLite and real IndexedDB in Chrome, and so do the backend's
(`test/support/backend_battery.dart`: over files on the VM, over OPFS in Chrome), both as
JavaScript and as WebAssembly; and the backend passes cellar's own conformance battery
over files and over OPFS. In a browser there is no database file to damage, no snapshot
and no path to import from, so a seed's steps of that kind do nothing there.

**What changed in cellar for this?**
Each change is a pull request to the fork: the conformance battery as a package of its
own, `cellar_test`, so that a backend outside cellar can run it; `FileMetadataStore.repair`
taking the partition (#32); the two-step write on `DataStore` (`stage`, `promote`,
`discardStaged`, `listStaged`, `stageFile`, `returnStaged`, #33); the Windows rename in
one step (#34); folders flushed (#35), off the calling isolate and shared (#37); and
`DataStore.listInOrder` (#36). The one-step `write` is unchanged, and nothing in cellar's
core depends on this package. In our fork of `idb_sqflite`: ranges of a composite key as
one index seek (#1, #2), and fewer statements a write (#3).

## 12. Edge cases: code that is there because something went wrong

The core of the package is short: stage, commit a record and a note, settle, clear; walk in
key order to repair. Much of the rest is there because a test, a measurement or a question
showed that the core alone was wrong in some case. Each such block carries a comment
`Edge case E<n>` in the code, naming what goes wrong without it and the test that guards
it, so that a refactor can tell the core from what protects it. **Removing one of these
makes its test fail**: each was checked by doing exactly that, except three. E10 and E21
show only in a browser, where the tests that found them hang or fail without them; E29 is
defence in depth behind E25, and no test reaches it alone. Where a removal passed every
test at first (E4, E7, E14, E19, and two kinds of test before), a test was written
until it did not.

| | Without it | Where | Found by | Guarded by the test |
| --- | --- | --- | --- | --- |
| E1 | A power cut undoes a rename whose note was cleared: the bytes go back to the staged folder, and the open would throw them away | `ComposedBackend.recover` (asks `keysNamingStaged`), `_dropIfLost` | writing this document | "a power cut that undid a rename after its note was cleared: the staged bytes are put in place, not thrown away" |
| E2 | Two writes to one key at once: the one whose record lost would keep its staged bytes for ever | `ComposedBackend._commit` | design | "writes, overwrites, deletes and copies of a few keys, all at once" |
| E3 | A file moved in (possibly the only copy) is lost when its record cannot be committed | `ComposedBackend.importFile`, `_commit` (`returnStaged`) | design | "a file moved in is given back when its record cannot be committed" |
| E4 | A read between a commit and its rename returns the old bytes under the new record | `ComposedBackend._ready` | a mutation no test caught | "a read of a key waits for the file operation owed for it, and sees the new bytes" |
| E5 | A rename that failed (a disk error) stays undone until the next open | `ComposedBackend._unsettled` | design | "a promotion that fails is done again by the next read" |
| E6 | A stream read of a lost file never drops its record (`yield*` hides the error) | `ComposedBackend.readStream` | a test | "a stream read that finds no file does the same" |
| E7 | A timed pass's recovery discards bytes a write has staged and not yet committed, when the commit is more than a minute slow: the record then names bytes that are gone | `ComposedBackend._committing` | design; a mutation no test caught | "leaves alone bytes that are staged and waiting for their commit, however old" |
| E8 | A write under a prefix being deleted loses its file | `ComposedBackend._settlePrefix` (files listed before records are read again) | a mutation | "a prefix delete and a write under it, in either order, end in sync" |
| E9 | Notes replayed as actions undo the last write of a key written, deleted and written again | `ComposedBackend._settle` (reads the record afresh) | design | "notes left for a key that was deleted and written again do not undo the last write" |
| E10 | Under dart2wasm (Dart 3.14) an `await` in the right of `&&` never completes when the left is false: a lookup hangs | `adopt`, `_dropIfLost` | the browser tests as WebAssembly | the browser tests, run with `-c dart2wasm` |
| E11 | A repair cut short is forgotten: the rest of the files never get records | `IdbFileMetadataStore._repair` (cursor and done in `repairs`) | the owner's question | "a kill during a repair leaves what it had done, and the next run goes on from there" |
| E12 | The walk misjudges what the cache changed after its listing: a delete ahead of it comes back as a record with no file; a record whose bytes landed late is dropped | `_noteChanged`, `_leftAlone`, the walk's `leftAlone` | reading the walk against the owner's questions | the tests of "what the cache changes while a repair walks" |
| E13 | A write committed before the mark, whose bytes land after the listing, is dropped | `_markNeeded` (owed notes become change notes) | the same | "a write whose file lands after the listing keeps its record, whatever the clock says" |
| E14 | A mark between the listing and the start of the run: the run takes the new generation with a listing from before it | `ComposedBackend._listing` (listed when listened to), the generation checked by each page | a test | "a listing is taken after the repair it is for is taken, so a mark that comes between is never missed" |
| E15 | Two tabs or processes each run the walk; or one that finds the lock held gives up, and a repair marked just as the holder lets go is never run | `RepairLock` (waits; held from the start of a run to its end), `ComposedBackend._startRepair` | the owner's question; a scenario seed (the giving up) | "a second backend over the same database waits for the lock, and finds the repair done"; "two runners at once leave the partition right, and the slower stops once the other is done"; the tests of `repair_lock_battery.dart` |
| E16 | A lock left held by a process that died stops every later repair | each `RepairLock` is released by the platform when its holder goes (`FileRepairLock`: the operating system; `WebLocksRepairLock`: the browser), and by a disposed backend | the owner's decision to replace the lease | "a repair lock held by a process that is killed is free at once"; "a backend that is disposed gives the lock up, and another takes the repair on" |
| E17 | A delete with no record leaves a file at the key: one put there from outside (a read still returns it), or one whose record a repair has not brought back (the walk brings it back) | `removeLogged`, `removePrefixLogged` (a note even with no record) | a scenario seed, and the scenario tests' model | "a delete of a key with a file put there from outside, and no record, removes the file"; "a delete of a key whose record is not back yet deletes its file too" |
| E18 | During a repair, an object whose record is not back yet is missing to lookups, copies and metadata changes | `ComposedBackend.head` (adopts), `_bringBack`, `copy` | the scenario tests' model | "an object looked up before the repair reaches it is found, and its record made there and then"; "while a lost database is repaired, a delete of an object whose record is not back yet stays deleted" |
| E19 | A record dropped by a read (its file gone) is made again from a listing that still shows the file | `commit`, `remove`, `removePrefix` note changes while pending | a mutation no test caught | "a record dropped because its file was gone is not made again from a listing that still shows the file" |
| E20 | A lookup adopts a file the cache just deleted | `adopt` (refuses a noted key, and a partition that is done) | design | "adopt leaves a key the cache changed while the repair was pending"; "adopt does nothing once the repair is done" |
| E21 | A browser ends a transaction that waits for a file read | the snapshot read before the transaction, in the walk and in `adopt` | the browser tests | the browser tests of the repair |
| E22 | A new, empty database's snapshot replaces the good one before the repair reads it | `OpenedMetadata` (`holdWhile`) | design | "the new database does not replace the snapshot before its records are back" |
| E23 | A listing out of key order is walked wrongly, and the cursor means nothing | the walk's `nextFile` (refused with an error) | design | "a listing that is not in the order of the keys is refused" |
| E24 | A total that damage made wrong stays wrong | the count compared at the end of a repair, `recountTotals` | design | "a total that is wrong is put right when the repair ends" |
| E25 | A crash in the middle of a commit gets a healthy database set aside: its journal cannot be rolled back read only | `inspectSqliteFile` (`_rollBack` first) | the kill test, now and then | "a kill in the middle of a transaction is rolled back at the next open, and the database is kept" |
| E26 | `idb_sqflite` empties a file at a newer internal version | `GuardedDatabaseFactory` | the spike, on a real file | "is refused by the guarded factory, and every row is still there" |
| E27 | `idb_sqflite` drops the tables of a file with bad bookkeeping | `inspectSqliteFile` | the spike, on a real file | "loses its rows when idb_sqflite opens it, which is why it is looked at first" |
| E28 | A change of package or layout damages the only copy | the copy before an upgrade, in `openSqliteMetadataStore` | design (D24) | "copies the file aside before it is opened, with its records" |
| E29 | A journal left beside the path is rolled back into the new database | the set-aside moves the journal with the file | design; defence in depth since E25 | the outcome only: "a file set aside leaves no journal beside the new database" |
| E30 | Files the OS cleared while the application was closed go unnoticed in short sessions | the looks at the open | the owner's question | "files the OS removed while the application was closed are noticed at the next open" |
| E31 | Files removed here and there go unnoticed: sixteen of the oldest almost never see them | the sweep: `ComposedBackend._sweepStep`, `startSweep` | the owner's question | "finds files removed from outside here and there, and a file added"; "goes on from where it stopped, a step at each look, listing only what is left" |
| E32 | A look for lost files reads a stale record, and a write of the key commits before the look drops it: the new record is dropped, the write's rename finds no record and deletes its bytes, and an acknowledged write is lost | `_dropIfLost` drops only an unchanged record (`removeIfUnchanged`, one transaction) | a scenario seed under load | "a look for lost files does not drop the record of a write committed meanwhile" |
| E33 | A staging's bytes are on the disk before its id is known; a look for leftovers took one that looked old (a stalled stream, a clock ahead of the disk's) and discarded it, and the write was acknowledged with the previous bytes, or none, at the key | `ComposedBackend._staging`, read in `recover` | a scenario seed | "a staging under way is not taken for a leftover, however old it looks" |
| E34 | A look for a lost file looked at the key, then at the staged place: another tab's rename between the two made both empty, and the record of a write in place was dropped | `_dropIfLost` (the staged place first, in the order a rename moves bytes) | a scenario seed with two tabs | "a look for a lost file that races another tab's rename keeps the record" |
| E35 | Another process took a staging for a leftover between its commit and its rename: the write was acknowledged with the previous bytes, or none, at the key | `ComposedBackend._failIfLost` (compares the key's size; the write fails with `StagedBytesLost`, and the record and the file at the key go) | a scenario seed | "a write whose staged bytes another process removed fails, and leaves nothing at the key"; "a write whose bytes another settle put in place first succeeds" |
| E36 | A whole read disagreed with the checksum this backend knew, and the object was judged damaged on that alone: what it knew was stale (another tab wrote the key since), or another tab's record was committed and its rename not done yet (the previous bytes at the key under the new record), and a good object, or a write in flight, was deleted | `ComposedBackend._dropIfDamaged` (the record read again, a rename on its way left alone, the file summed again) | writing the checksum against the cases of E34 | "a read that disagrees with a checksum another tab has replaced is not taken for damage"; "a read while another tab's rename is on its way is not taken for damage" |
| E37 | A record a repair made took the snapshot's checksum for a file of the same size, which held a later write that happened to be as long: a good object was judged damaged at its next read, and deleted | `IdbFileMetadataStore._adopted` (the checksum only for the same size and the same time) | a scenario seed after a lost database | "a record a repair makes takes its checksum from the snapshot, for the same write only" |
| E38 | A sweep found a file of another size than its record's summed bytes, took the file's size as it does for any record, dropped the checksum with it, and the torn bytes were read back as the object | `IdbFileMetadataStore._repair` (the record dropped with a note), `ComposedBackend._settleDamaged` (the file deleted through the journal) | the sweep coming to run at every open | "a sweep takes a file of another size than its summed bytes for damage: the object goes"; "a repair that finds a file of another size than its summed bytes drops the record, with a note, and says so" |
| E39 | `repaired` returned at once for a sweep that a timed pass (or the open) had asked for and not yet begun, which is its first moments: it reads where the last one stood, and marks the partition. A caller that waited for it then read the records and the totals while the sweep dropped a record between the two reads: a total one record short of its records | `ComposedBackend.repaired` (also waits for the sweep asked for, `_checking`) | a scenario seed (25, in about one run of six), after the sweep began to run at every open | "repaired waits for a sweep a timed pass asked for, though its repair has not begun" |
| E40 | One settle at a time: a write that arrived while a burst was settling waited for the whole of it (94 to 102 ms against 6.4 alone, a write begun 20 ms into a burst of 50). A cost, not a wrong answer | `ComposedBackend._settleInOrder`, `_settlePending` (the settles that wait in the queue are one entry, sixteen at a time, a key asked for twice once) | the owner's question whether a burst delays the files the application waits for | "a burst's settles run together, at most sixteen at once"; "a key written twice in a burst is settled once, and the others are not held up"; "a settle that fails fails its own writes only, and is done again by the next read"; "a prefix delete in the queue between the settles of a burst leaves what it should" |
| E41 | A directory written by `FileSystemBackend` is opened with this backend and nothing says so: each `.meta.json` sidecar is taken for an object of its own (listed, counted, evicted), and the content types and metadata it held are lost | `ComposedBackend._listNoticingSidecars`, `_noticeSidecar`, `_reportSidecars` (told once, when the repair's listing ends, through `onError`, as `LegacySidecarsFound`; nothing is deleted or skipped: a key that is a valid key of this backend must not be hidden) | the owner's question, asked of what happens when a backend is switched | "a directory the file system backend wrote is reported, and left as it was"; "a directory this package wrote is not reported, and neither is a key that only looks like a sidecar" |
