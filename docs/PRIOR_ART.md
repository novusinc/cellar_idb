# Keeping metadata and files in sync: how others do it

Created 2026-11-29 · Updated 2026-11-29 (our journal compared with ext4's, DiskLruCache's and BlueStore's; points 3 to 5 done; three of the takeaways done)

`cellar_idb` keeps an object's bytes in a file and its record in a database, and has to
keep the two in sync with no transaction that covers both. This is an old problem. This
document collects how file systems, caches, storage engines and indexers solve it, what
that says about this package's design, and the options it suggests. Where a claim comes
from a source, the source is linked; where it comes from a summary of a source rather than
the source itself, it says so.

## The short answer

Five approaches recur:

| Approach | Who | The idea |
| --- | --- | --- |
| 1. **Write the data first, then commit the record; journal the intent** | ext4 (`data=ordered`), Android's `DiskLruCache` (OkHttp, Glide), Ceph BlueStore for new data, **this package** | the record never names bytes that are not there; a crash in between is finished or undone at the next start |
| 2. **The files are the truth; the index is a cache** | Chromium's Simple Cache, Firefox's cache2 | every file carries its own key and metadata; the index only speeds things up, may be stale, and is rebuilt from the files |
| 3. **Write elsewhere, then commit a pointer** | Ceph BlueStore, Git, copy-on-write file systems | nothing live is overwritten; the commit of the pointer is the one atomic step; what nothing points to is garbage |
| 4. **One store for both** | SQLite (small blobs), the browser's IndexedDB | the bytes are in the database, so one transaction covers both |
| 5. **An index of files you do not own** | Syncthing, Android's MediaStore | change notifications, plus full rescans, because notifications miss things |

**What it says about this package.** Its core (approach 1) is the standard one, in the same
order as ext4 and BlueStore, and stricter than `DiskLruCache`. What no system found here
does is the part that produced most of this package's bugs: **repairing a large index
exactly, while the store is in use, across processes**. Chromium accepts a stale index and
fixes it lazily; Firefox re-derives each index entry from its file; `DiskLruCache` throws
the cache away. See *Options* below.

## System by system

### ext4, ordered journaling

ext4's default mode journals **metadata only**, and writes a file's data **before** the
metadata that points to it is committed to the journal: "All data are forced directly out
to the main file system prior to its metadata being committed to the journal"
([kernel admin guide](https://www.kernel.org/doc/html/v4.20/_sources/admin-guide/ext4.rst.txt)).
So metadata never points at blocks that were not written, though a crash can leave a
file's data updated without its metadata
([MIT 6.828 notes](https://pdos.csail.mit.edu/6.828/2018/lec/ext4.txt),
[kernel docs](https://kernel.org/doc/html/v6.19/filesystems/ext4/journal.html)).
A separate tool, `fsck`, repairs what the journal does not cover.

*This package does the same*: bytes staged and flushed, then one transaction commits the
record and a note, then the file is put in place.

### Android's DiskLruCache (OkHttp, Glide, Coil)

One append-only **journal** and one file per value
([source](https://raw.githubusercontent.com/JakeWharton/DiskLruCache/master/src/main/java/com/jakewharton/disklrucache/DiskLruCache.java)):

- `DIRTY` lines "track that an entry is actively being created or updated"; `CLEAN`
  lines "track a cache entry that has been successfully published"; `REMOVE` and `READ`
  (for least recently used) follow.
- An edit appends `DIRTY` and flushes the journal "before creating files to prevent file
  leaks", writes `key.i.tmp`, renames it to `key.i` on commit, then appends `CLEAN`.
- At open, "DIRTY lines without a matching CLEAN or REMOVE indicate that temporary files
  may need to be deleted", and "dirty entries are assumed to be inconsistent and will be
  deleted": **both** files go, so an interrupted overwrite also loses the old value.
- A journal that does not parse: the whole cache directory is deleted ("This will delete
  all files in the cache directory including files that weren't created by the cache").
- Nothing is fsynced: no durability across a power cut.

**Its rule is: when in doubt, throw it away.** It can, because it is a cache.

### Chromium's Simple Cache

From the [design document](https://www.chromium.org/developers/design-documents/network-stack/disk-cache/very-simple-backend/)
(which says it is "significantly out-of-date"):

- "Each entry is stored in a single file", holding "a magic number and version field",
  "the full url, length prefixed", "chunks of data, length prefixed, compressed and
  checksummed", and "an EOF record". **The file says what it is.**
- An index file, `00index`, holds "entry hashes for records, together with simple
  eviction information". It is "flushed on shutdown, and periodically while running".
- After a crash "the browser will have a stale index, and thus will need to periodically
  iterate over the cache directory to find entries in the directory not mentioned in the
  index", and "the simple backend can operate without the IO thread index by directly
  opening files in the directory".

**The index is a hint.** Staleness costs speed or eviction accuracy, never a wrong answer.

### Firefox's cache2

From the [design document](https://firefox-source-docs.mozilla.org/networking/cache2/doc.html)
(entry layout read directly; the index's behaviour from a summary of the same page, and
from its tests):

- "Each disk cache entry is stored as a single file", with the data "followed by a
  metadata block at the very end": the key, the headers, the fetch count, the frecency.
- The index is persisted with a journal of changed records. After a clean shutdown it is
  read and the journal merged; after an unclean one the entries folder is walked to
  reconcile it; when it is missing or corrupt, it is rebuilt by reading every entry file's
  metadata, and the cache serves requests meanwhile (summary). One of its tests corrupts
  the index and checks that the next start rebuilds it from the entry files, which stay
  readable ([test](https://searchfox.org/firefox-main/source/netwerk/test/unit/test_cache2-39-index-corruption-recovery.js)).

**Again the files are the truth.** An index entry is a copy of what its file says, so
copying it again, late or twice, converges.

### Apple's URLCache

A SQLite database, `Cache.db`, and a folder, `fsCachedData`, for larger response bodies
([developer forums](https://developer.apple.com/forums/thread/74020),
[NSHipster](https://nshipster.com/nsurlcache/)). The same shape as this package; how the
two are kept in sync is not documented.

### Ceph BlueStore

"BlueStore first writes any new data to unallocated space on a block device, and then
commits a RocksDB transaction that updates the object metadata to reference the new region
of the disk" ([Red Hat](https://docs.redhat.com/en/documentation/red_hat_ceph_storage/6/html/administration_guide/bluestore)).
Small overwrites are deferred through the database's write-ahead log. The reason for the
design, from its author: "We can't overwrite a POSIX file as part of a atomic
transaction" ([Ceph tech talk](https://pt.slideshare.net/Inktank_Ceph/ceph-tech-talk-bluestore)).
Space allocation lives in the same database, so an unreferenced region is free space, not
an orphan.

### Git

Objects are written to a temporary file and renamed to their content-addressed name; refs
are written to a lock file and renamed into place
([Git list](https://lore.kernel.org/r/95315f35a283feabe301b24d2d465a8ae141b139.1632514331.git.gitgitgadget@gmail.com)).
An object found empty after a hard power-off led to a proposal to fsync the fan-out
directory after the rename (same thread).

### Nix

A SQLite database of valid store paths beside the store itself; `nix-store --verify`
"verifies the internal consistency of the Nix database, and the consistency between the Nix
database and the Nix store. Any inconsistencies encountered are automatically repaired"
([man page](https://www.mankier.com/1/nix-store-verify)).

### SQLite: bytes in the database

For blobs "smaller than 100KB, reads are faster when the BLOBs are stored directly in the
database file"; larger ones are faster as separate files
([Internal versus external BLOBs](https://sqlite.org/intern-v-extern-blob.html)). For 10 KB
blobs, SQLite is about 35% faster than separate files on Android, and uses about 20% less
space ([35% faster than the filesystem](https://www2.sqlite.org/fasterthanfs.html)).

### Indexers: Syncthing, Android's MediaStore

Syncthing keeps a database of the files it syncs, watches the folder for changes, and
still rescans it fully (hourly by default), and its documentation advises keeping the full
scans on with the watcher, since a watcher can miss changes
([Syncthing docs](https://docs.syncthing.net/users/syncing)). MediaStore removes the entries
of files that no longer exist in a scan before the main one
([AOSP commit](https://android.googlesource.com/platform/frameworks/base/+/307d424467daf82542715c66735daebd87af6dce)).
Neither owns its files, and neither treats its index as exact between scans.

### What goes wrong in practice

Pillai et al. studied eleven widely used applications (SQLite, PostgreSQL, LevelDB, LMDB,
Git, Mercurial, HDFS, ZooKeeper and others) and found 60 crash vulnerabilities
([OSDI 2014](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai)):
"Applications are extremely vulnerable to system calls being persisted out of order; we
find 27 vulnerabilities", and seven applications lose durability, six of them for want of an
fsync on a directory: "An fsync() on a file does not guarantee that the file's directory
entry is also persisted." Their conclusion is that these protocols are "complex and hard to
isolate and understand", and that recovery code is "infrequently executed and insufficiently
tested".

## What this says about cellar_idb

1. **The core is the standard design.** Stage and flush the bytes, commit the record and a
   note in one transaction, then rename: the order of ext4's ordered mode and of
   BlueStore's new data, with a transactional journal in place of `DiskLruCache`'s text
   file, and a recovery that finishes an interrupted write instead of discarding it. Its
   crash windows are each a test, and real kills are tested.
2. **The hardest part is ours alone.** The bugs fixed in the rebuild (now the repair) all
   come from repairing a large partition **exactly, in the background, while it is written,
   and across tabs**: the change notes, one runner at a time, the generations, adoption on lookup.
   Chromium settles for a stale index; Firefox re-derives an entry from its file;
   `DiskLruCache` deletes. None of them repairs a database whose files cannot describe
   themselves while it is in use.
3. **A durability gap after a power cut, now closed on Android, iOS, macOS and Linux.** The
   bytes were fsynced, but not the folder after a file was created or renamed, which is
   what the study above found missing in six of eleven applications.
   - **`dart:io` cannot flush a folder.** Its `File.open` refuses one before calling the
     system (`runtime/bin/file_macos.cc` and `file_linux.cc`: "Only accept regular files,
     character devices, and pipes", `EISDIR`), and confirmed by running it.
   - **`dart:ffi` can:** `open` the folder read only, flush it, `close` it. The fork does
     this now (PR #35): the staged folder after a staging, the key's folder after a
     promotion, a new folder in its parent. Measured on macOS, per write: 0.24 ms without,
     0.27 ms with an `fsync` of both folders (`tool/bench_folder_sync.dart`).
   - **On Apple platforms `fsync` is not enough.** Apple's `fsync(2)` page: the drive "may
     also re-order the data so that later writes may be present, while earlier writes are
     not. This is not a theoretical edge case." `F_FULLFSYNC` (51) flushes the drive (10.8
     ms a write here); `F_BARRIERFSYNC` (85, "fsync + issue barrier to drive", from the
     SDK's `fcntl.h`) keeps the order (1.36 ms), and is what the fork uses there. The order
     is what this design needs (bytes before the record that names them); the database's
     commit keeps its own, by SQLite's setting on the device.
   - **On Windows,** `dart:io`'s rename already asks for it: `MoveFileExW` with
     `MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH` (`runtime/bin/file_win.cc`).
   - **In a browser,** OPFS has no flush; the browser decides.
4. **The rename is now atomic on Windows too, and still not promised in a browser.** A
   promotion is `File.rename`, POSIX `rename(2)` within one volume (the staged folder is
   inside the data store), which replaces the destination atomically. cellar's
   `renameOver` on Windows, in upstream's first commit, moved the old file away (so that
   it could go while open) and then renamed, leaving a moment with no file at the key; the
   fork's PR #34 tries `dart:io`'s atomic replace first and falls back only when it is
   refused (the old file held open, which Windows forbids replacing). In a browser,
   `move()` exists, but it was shipped before it was specified, whether it may overwrite
   has changed ([Mozilla bug 1799237](https://bugzilla.mozilla.org/show_bug.cgi?id=1799237)),
   and it may be a copy and a delete underneath
   ([proposal](https://github.com/a-sully/fs/blob/e82fb4eea28b9964a0e16b3671d779527a7b9bcc/MovingNonOpfsFiles.md));
   the journal is what keeps it right after a crash.
5. **Memory, now one folder at a time.** A repair listed a partition's files whole and
   sorted: the process grew by about 61 MB while a listing of 50,000 files was held
   (`tool/bench_listing_memory.dart`, macOS), for the whole repair. The fork's
   `listInOrder` (PR #36) walks one folder at a time, in key order. With the application's
   keys (a folder a file) the partition's own folder still holds a name a file: 50,000
   names are 13 MB, and the walk peaks at about 37 MB with what it reads on the way
   (`DESIGN.md` section 6). The keys stay unsharded (the owner's decision).

## Our journal next to theirs

Three of the systems above keep a journal of their own. Compared on what matters here:

| | ext4 (jbd2, ordered mode) | DiskLruCache | Ceph BlueStore | cellar_idb |
| --- | --- | --- | --- | --- |
| What is journaled | metadata blocks, as redo records in a circular log | one text line per event (`DIRTY`, `CLEAN`, `REMOVE`, `READ`) | metadata, in RocksDB's write-ahead log; small writes' data too ("deferred") | a record and a note, in one database transaction |
| Data | written before the metadata commit | a temp file renamed on commit | written to free space, never over live data, before the commit | staged and flushed, then renamed over the key after the commit |
| Flushes | grouped: one commit for every operation of the last few seconds (`commit=5`) | none | grouped by RocksDB | one database commit per write, plus the file's and its folders' |
| A torn journal or data | journal checksums (`journal_csum_v3`) detect a torn commit at replay | the journal is not checksummed; one that does not parse deletes the cache | a checksum on every block of data, checked on every read | SQLite's journal for the database; the bytes have none |
| An interrupted overwrite | replayed or discarded whole | **both** old and new values deleted | the old data is untouched until the commit | finished at the next open, or the old value kept |
| The metadata lost | `fsck` rebuilds from the disk's structures | the cache is deleted | not recoverable on the device (the database is the truth; Ceph copies the data back from other replicas) | an exact repair from the files and a snapshot |

**More robust?** Each is robust in a way this package cannot copy whole. ext4 and BlueStore
own the block device and checksum what they write, so they notice a torn or rotted block,
which this package does not: nothing here reads the bytes (a file changed to other bytes
of the same size is not found, `DESIGN.md` section 5). DiskLruCache is the least robust and
can be, because it is a cache: it loses the old value of an interrupted overwrite, has no
durability across a power cut, and deletes everything on doubt. This package keeps the old
value or finishes the new one, is durable across a power cut where the platform lets it
flush, and repairs a lost database exactly, which none of the three attempts.

**Faster?** All three spend less per write in a burst. ext4 and RocksDB **group commits**, so a burst
of a hundred writes is one flush, not a hundred; DiskLruCache does not flush at all; and
BlueStore puts small writes' data in its log with the metadata, one commit and no file.
Here a write is a staging with its flushes, one SQLite transaction (21 calls through
`idb_sqflite`, each a platform-channel round trip with `sqflite` on a phone), and a rename
with its folder's flush: 2.4 ms on a Mac, more on a phone.

**What we could take from them**, each measured; the first three are done (2026-11-29,
`DESIGN.md` section 3):

1. **A checksum in the record** (BlueStore). *Done: a CRC-32, checked at the first whole
   read of an object a session (`checkEveryRead` for every one).* Computed while the bytes are staged (they pass
   through anyway), and checked when an object is read whole, it would find a torn file
   after a power cut and a file changed from outside at the same size, the two things the
   repair cannot see. Content-keyed files already have their digest in the key; this is
   for the others (URL-keyed images).
2. **Group commit** (ext4, RocksDB). *Done, for record writes and removals, and for reads
   of one record; with the folder flushes shared the same way. A burst of 50 writes: 155
   to 166 ms where it was 230 to 253; and with the file operations of a burst settled
   together, the last of the 50 is acknowledged at 51 to 53 ms.* Writes that arrive together (a screen of thumbnails)
   committed in one transaction: one flush for the burst. A write's acknowledgement then
   waits for its group. The notes' clearing is batched this way already.
3. **Fewer calls to the database** on a phone. *Done in part: 15 calls a write where it
   was 21, and 9.3 in a burst, by two changes to our `idb_sqflite` fork (the version looked
   at once a transaction, a record's index rows in one batch).* Most of a write's 21 calls are
   `idb_sqflite`'s translation of one IndexedDB transaction into SQL. `sqflite_common_ffi`
   on iOS and Android (no platform channel) is the first thing to measure.
4. **Small objects in the database** (BlueStore's deferred writes; SQLite below 100 KB):
   option D below.
5. **No flushes for a cache that may be lost** (DiskLruCache): a cache partition could skip
   its folder flushes, the 1.1 ms of Apple's barrier. Not without (1): after a power cut a
   record could name a file that is not whole.

## Options

**A. Keep the design.** The journal, and an exact repair that runs in the background while
the partition is used. It is now tested heavily (seeded scenarios, real kills, every guard
removed once). Its cost is that its most intricate part is also the one that runs least.

**B. Caches are disposable; only what cannot be fetched again is repaired.** *(Rejected by
the owner, 2026-11-29: some partitions hold files that exist only on the device, and
downloading a large cache again is a regression.)* The `DiskLruCache` rule, per partition: when the database is lost or fails its check, a cache
partition's files are deleted and it starts empty; it fills again from the network. A
partition that holds what cannot be fetched again (the application's `sources`, unsent
originals: a handful of files) is repaired before the backend is used, with the partition
held, which takes milliseconds and needs no concurrency rules. Files removed or added from
outside are found by reads and by a scheduled sweep that walks the partition a page at a
time, deciding each key while its file operations are held, so it needs no change notes.
**What it removes:** the change notes, one runner at a time, the generations, adoption on lookup, and
the snapshot for caches. **What it costs:** a cache downloads again after a lost database,
which is rare.

**C. The files are the truth, the database an index of them** (Chromium, Firefox). Each
object's record travels with its bytes, in the same file and the same rename, and the
database is rebuilt from the files with nothing lost (no snapshot needed); an index entry is
always a copy of its file's, so races converge. **What it costs:** `materialize` would hand a
player a file with a header or trailer in it; a change of metadata, and every use noted for
least recently used, either rewrites the file or lives only in the index (lost on a
rebuild, as Firefox accepts); and a lookup is not trusted without opening the file.

*How the two browsers put the metadata in the file.* Chromium's entry file (from
[`simple_entry_format.h`](https://chromium.googlesource.com/chromium/src/+/main/net/disk_cache/simple/simple_entry_format.h)):
a header (a magic number, a version, the key's length and hash), the key, the body, an EOF
record with the body's CRC32, then the HTTP headers, then an EOF record with their size; it
reads the end first, because the headers are on the critical path. Firefox's: the body,
then a metadata block (the key, the headers, the fetch count, the frecency), then a 32-bit
offset of that block at the very end. For this package that means:

- **The file is no longer the plain file.** Chromium's body sits between a header and a
  footer; Firefox's starts at byte 0 but has a trailer. A path handed to an image decoder,
  a video player, an upload or a share sheet would hand them the extra bytes, so the
  application would need a copy of the body alone (a cost for every large file), or an
  offset and a length, which most of those take no argument for.
- **The metadata alone can be changed**, as both do, by rewriting the tail of the file
  (the block after the body). That is not atomic with the rest unless the whole file is
  copied and renamed; a torn tail is detected by its checksum and the entry dropped, which
  a cache accepts and a store of files that exist only on the device does not.
- **Queries go to an index derived from the files**, as now (Chromium's holds a hash, the
  last use and a size; Firefox's a few more fields), and an index that is stale gives stale
  answers until it is rebuilt by opening every file.

**D. Small objects in the database** (SQLite below about 100 KB). Avatars, icons, favicons
and posters in one transaction with their record: no file, nothing to keep in sync, and
faster to read. Large objects stay as files, under A or B. **What it costs:** a database that
grows with the cached images, and a byte path (not a file path) for showing them.

**E. Write elsewhere, commit a pointer** (BlueStore, Git). Each write is a new file that is
never overwritten, the record names it, and the commit is the only step; what no record
names is garbage. It removes the rename over a key and the settle step (edge cases E4, E5,
E9), but not the repair of a lost database, which can no longer tell from the files which
version of a key was the live one.

**Chosen (owner, 2026-11-29): A, made incremental** (B was rejected). The repair stays the
way to recover a lost database. Done: a sweep, the same exact repair run as routine, all of
it at every open (the owner, later the same day; it was a few pages at each open at first),
remembering where it is if cut short, so that every file and record is compared at every
open (files added from outside included); a listing in key
order, one folder's names in memory (point 5); the platforms' own locks in place of the
timed lease, documented as load-bearing only for "the work is not done twice"; the folder
flush of point 3, with the barrier on Apple platforms; and the Windows rename of point 4.
Undecided: sharded keys (point 5). D is worth doing later for small images.
