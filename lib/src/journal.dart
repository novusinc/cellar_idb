import 'package:cellar/cellar_lowlevel.dart';

/// A file operation the database says is owed: the file of [key], or the files under
/// [prefix], may not yet be what the records say. It is written in the transaction that
/// changes the record, and cleared once the files match their records.
///
/// It names a place and not an action. What is owed is always "make the file match the
/// record as it is now": promote the staged bytes the record names, or delete the file
/// of a key that has no record. So doing it twice, or doing a stale one after later
/// changes, cannot undo anything.
class OwedOperation {
  /// A note [id] for [partition], about one [key] or everything under [prefix], made
  /// at [at].
  const OwedOperation({
    required this.id,
    required this.partition,
    this.key,
    this.prefix,
    required this.at,
  }) : assert((key == null) != (prefix == null), 'a key or a prefix');

  /// The note's number: later notes have larger ones.
  final int id;

  /// The partition whose files are owed.
  final String partition;

  /// The key whose file is owed, or null when a prefix is.
  final String? key;

  /// The prefix whose files are owed, or null when a key is.
  final String? prefix;

  /// When the note was written.
  final DateTime at;

  @override
  String toString() =>
      'OwedOperation($id, $partition, ${key ?? '$prefix*'}, $at)';
}

/// A record, and the staged object its bytes are promoted from.
class JournalEntry {
  /// An entry.
  const JournalEntry(this.info, this.staged, {this.checksum});

  /// The record.
  final ObjectInfo info;

  /// The id of the staged object this record was committed for, or null when its
  /// bytes were already at the key (a record made by a repair). After the promotion
  /// the id stays, and names nothing that is staged any more.
  final String? staged;

  /// The CRC-32 of the bytes (`Checksum`), or null when they were not summed: a file
  /// moved or copied in by path, a record a repair made with no snapshot of it, or one
  /// whose file a repair found at another size.
  final int? checksum;
}

/// A [FileMetadataStore] that is also the journal of the file operations its records
/// imply, which is what lets a backend keep a file and its record in sync across a
/// crash without ever listing the files.
///
/// The rule a backend follows with it:
///
/// 1. New bytes are **staged** in the data store: they are in no listing and at no key.
/// 2. **One transaction** writes the record (naming the staged bytes), the partition's
///    total and a note that the key's file is owed ([commitStaged]); a delete removes
///    the record and writes the same note ([removeLogged]).
/// 3. The file is made to match the record (the staged bytes renamed over the key, or the
///    file deleted), and the note cleared ([clearOperations]).
///
/// A process that dies after step 2 leaves the note; the next open reads the notes
/// ([owedOperations]) and does step 3. One that dies before step 2 leaves staged bytes
/// no record names, which are discarded. Either way, once that open has finished, every
/// record has its file and every file has its record.
abstract interface class JournaledMetadataStore implements FileMetadataStore {
  /// Keeps these records in or out of the device's backups with the objects of [data],
  /// whose records they are: a store told `osBackup: false` (a [BackupExcludable] that
  /// says so) must leave nothing about its objects in a backup. Asked for each partition
  /// before anything of it is written.
  ///
  /// One database cannot be both: throws a [StateError] for a store that differs from
  /// one this database already follows. Partitions that differ need a database each.
  Future<void> followBackupOf(DataStore data);

  /// Writes [info] as the record of its key in [partition], naming [staged] as the
  /// staged object that holds its bytes and [checksum] as their CRC-32, if they were
  /// summed; updates the partition's total; and notes that the key's file is owed. In
  /// one transaction, which may be shared with other writes and removals that arrive
  /// at the same moment (group commit): all of them are committed, or none. Returns the
  /// note's id.
  Future<int> commitStaged(
    String partition,
    ObjectInfo info, {
    required String staged,
    int? checksum,
  });

  /// Removes the record of [key] in [partition], if there is one, takes its size off
  /// the total, and notes that the key's file is owed. One transaction, which may be
  /// shared as [commitStaged]'s is. Returns the
  /// note's id. The note is written even with no record: a file may be at the key with
  /// none (put there from outside, or one whose record a repair has not brought back
  /// yet), and after a delete nothing is at the key.
  Future<int> removeLogged(String partition, String key);

  /// Removes the records of [partition] whose key starts with [prefix], takes their
  /// sizes off the total, and notes that the files under the prefix are owed. One
  /// transaction. Returns the note's id, written even with no such record (as for
  /// [removeLogged]).
  Future<int> removePrefixLogged(String partition, String prefix);

  /// The record of [key] in [partition] and the staged object it names, or null.
  Future<JournalEntry?> entry(String partition, String key);

  /// The records of [partition] whose metadata holds [md5] under `md5MetadataKey`, by key,
  /// answered from an index: no record is read to find them and no file is. A record with
  /// no such metadata is not found.
  Future<List<ObjectInfo>> withMd5(String partition, String md5);

  /// Removes the record of [key] in [partition] if it is still the one [seen] (the same
  /// staged object, size and time), in one transaction, and takes its size off the
  /// total. Returns whether it did. For a record judged lost (its file gone): a write
  /// committed since the judgement has a record of its own, which must stay.
  Future<bool> removeIfUnchanged(
    String partition,
    String key,
    JournalEntry seen,
  );

  /// For every record of [partition] whose key starts with [prefix], the staged object
  /// it names (null when it names none).
  Future<Map<String, String?>> stagedUnder(String partition, String prefix);

  /// Which records of [partition] name one of the staged objects [staged]: for each
  /// that is named, the key of the record that names it. For staged bytes found with
  /// no note: a record may name them all the same (a rename that a power cut undid
  /// after its note was cleared), and then they are owed to that key, not rubbish.
  Future<Map<String, String>> keysNamingStaged(
    String partition,
    Set<String> staged,
  );

  /// Replaces the content type and the caller's metadata of [key], and nothing else:
  /// its size, times, use and the staged object it names stay. Throws
  /// `FileNotFoundError` when there is no such record.
  Future<void> replaceMetadata(
    String partition,
    String key, {
    String? contentType,
    Map<String, String> metadata = const {},
  });

  /// The notes of [partition] that have not been cleared, oldest first; with [before],
  /// only those written earlier than it.
  Future<List<OwedOperation>> owedOperations(
    String partition, {
    DateTime? before,
  });

  /// Whether a note is owed for [key] in [partition], or for a prefix it starts with.
  Future<bool> isOwed(String partition, String key);

  /// Clears the notes [ids]: their files are in sync.
  Future<void> clearOperations(Iterable<int> ids);

  /// Brings the records of [partition] in sync with its files, [dataListing], which
  /// must be **in the order of the keys** and **taken after the repair became
  /// pending** (the database is new, or [markRepairNeeded] was called). See
  /// [repairFrom], which asks for the listing itself, at the right moment and from
  /// where an earlier run stopped; this is that with a listing of every file.
  @override
  Future<RepairReport> repair(
    String partition,
    Stream<DataEntry> dataListing, {
    Duration pause,
    int pageSize,
    bool Function()? stop,
    void Function(RepairState state)? onProgress,
  });

  /// Brings the records of [partition] in sync with its files. [listing] is asked once,
  /// after this run has read where the repair stands, for the files whose keys come
  /// after the given key (null: every file), **in the order of the keys**
  /// (`DataStore.listInOrder` is one). It changes only what differs, and leaves alone
  /// every key the cache changed while the repair was pending and every key with a file
  /// operation owed: the journal keeps those in sync, and the listing may be older than
  /// they are. In pages that write at most [pageSize] records, each its own transaction,
  /// with [pause] between them; how far it got is written down with each page, so a
  /// repair that is cut short takes up where it stopped the next time, and lists only
  /// what is left. [stop], asked between pages, ends this run early. A partition that
  /// is in sync is left as it is. Each page checks that the repair is still this run's
  /// (not marked again, not finished by another), so the result is right however many
  /// run at once; the caller's lock is what keeps it to one. The report is of the whole
  /// repair, every run of it.
  ///
  /// [onDamaged] is told of each record the repair dropped as damaged (a checksummed
  /// record whose file has another size), with the note it wrote for the key's file: the
  /// caller settles it (deletes the file), and an open settles it after a crash.
  Future<RepairReport> repairFrom(
    String partition,
    Stream<DataEntry> Function(String? after) listing, {
    Duration pause,
    int pageSize,
    bool Function()? stop,
    void Function(RepairState state)? onProgress,
    void Function(String key, int note)? onDamaged,
  });

  /// Where the repair of [partition] stands in this database. A partition that was
  /// never repaired here is pending from the start: that is what a database that was
  /// lost and made again looks like.
  Future<RepairState> repairState(String partition);

  /// Says that the records of [partition] may no longer match its files (some were
  /// removed from outside), so that its next repair starts from the beginning. From
  /// then until the repair is done, the store notes every key the cache changes. Call
  /// it before the listing for the repair is taken.
  Future<void> markRepairNeeded(String partition);

  /// Begins a routine sweep of [partition], when it is in sync: the same walk as a
  /// repair (from the beginning, every change noted until it is done), marked as a
  /// sweep, which a backend runs a few pages at a time. Nothing when a repair or a
  /// sweep is pending. Returns whether one was begun.
  Future<bool> startSweep(String partition);

  /// The number of records in [partition], from its totals row (one read).
  Future<int> count(String partition);

  /// The database's name: what a lock on a partition's repair is named after.
  String get databaseName;

  /// Makes a record for the file [file] of [partition], if it has none, its repair is
  /// pending, and the cache has not changed the key since (nor owes it a file
  /// operation), taking from the latest snapshot what the bytes do not say. Returns
  /// whether it did. For a lookup that arrives before a repair has reached the key:
  /// the object is there, and only its record was lost. [file] must have been looked at
  /// after the repair became pending.
  Future<bool> adopt(String partition, DataEntry file);
}

/// Where a partition's repair stands.
class RepairState {
  /// A state.
  const RepairState({
    required this.done,
    this.cursor,
    this.sweep = false,
    this.doneAt,
    required this.soFar,
  });

  /// Whether the records of the partition have been brought in sync with its files
  /// since this database was made (or since they were last said to need it).
  final bool done;

  /// The last key a repair that is not [done] has dealt with, in the order of the
  /// keys, or null when it has not begun. The next run takes up after it.
  final String? cursor;

  /// Whether it is a routine sweep (begun by [JournaledMetadataStore.startSweep]),
  /// not a repair after a loss: the records are all there, and a lookup need not look
  /// for a file.
  final bool sweep;

  /// When the last repair or sweep finished, if it has.
  final DateTime? doneAt;

  /// What the repair has done so far, over every run of it.
  final RepairReport soFar;

  @override
  String toString() =>
      'RepairState(done: $done, cursor: $cursor, '
      '${sweep ? 'a sweep, ' : ''}$soFar)';
}
