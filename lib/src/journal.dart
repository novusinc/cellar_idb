import 'package:cellar/cellar_lowlevel.dart';

/// A file operation the database says is owed: the file of [key], or the files under
/// [prefix], may not yet be what the records say. It is written in the transaction that
/// changes the record, and cleared once the files have been brought into line.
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
  const JournalEntry(this.info, this.staged);

  /// The record.
  final ObjectInfo info;

  /// The id of the staged object this record was committed for, or null when its
  /// bytes were already at the key (a record made by a rebuild). After the promotion
  /// the id stays, and names nothing that is staged any more.
  final String? staged;
}

/// A [FileMetadataStore] that is also the journal of the file operations its records
/// imply, which is what lets a backend keep a file and its record in step across a
/// crash without ever listing the files.
///
/// The rule a backend follows with it:
///
/// 1. New bytes are **staged** in the data store: they are in no listing and at no key.
/// 2. **One transaction** writes the record (naming the staged bytes), the partition's
///    total and a note that the key's file is owed ([commitStaged]); a delete removes
///    the record and writes the same note ([removeLogged]).
/// 3. The file is brought into line (the staged bytes renamed over the key, or the
///    file deleted), and the note cleared ([clearOperations]).
///
/// A process that dies after step 2 leaves the note; the next open reads the notes
/// ([owedOperations]) and does step 3. One that dies before step 2 leaves staged bytes
/// no record names, which are discarded. Either way, once that open has finished, every
/// record has its file and every file has its record.
abstract interface class JournaledMetadataStore implements FileMetadataStore {
  /// Writes [info] as the record of its key in [partition], naming [staged] as the
  /// staged object that holds its bytes; updates the partition's total; and notes that
  /// the key's file is owed. One transaction. Returns the note's id.
  Future<int> commitStaged(
    String partition,
    ObjectInfo info, {
    required String staged,
  });

  /// Removes the record of [key] in [partition], takes its size off the total, and
  /// notes that the key's file is owed. One transaction. Returns the note's id, or null
  /// when there was no record (and so no file to remove).
  Future<int?> removeLogged(String partition, String key);

  /// Removes the records of [partition] whose key starts with [prefix], takes their
  /// sizes off the total, and notes that the files under the prefix are owed. One
  /// transaction. Returns the note's id, or null when there was no such record.
  Future<int?> removePrefixLogged(String partition, String prefix);

  /// The record of [key] in [partition] and the staged object it names, or null.
  Future<JournalEntry?> entry(String partition, String key);

  /// For every record of [partition] whose key starts with [prefix], the staged object
  /// it names (null when it names none).
  Future<Map<String, String?>> stagedUnder(String partition, String prefix);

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

  /// Clears the notes [ids]: their files are in line.
  Future<void> clearOperations(Iterable<int> ids);
}
