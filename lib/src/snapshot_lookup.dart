/// What a snapshot holds about one object, which a repair may take for an object whose
/// record was lost: everything about it that is not in its bytes.
class SnapshotRecord {
  /// A record of [partition]'s [key], [size] bytes long when it was taken.
  const SnapshotRecord({
    required this.partition,
    required this.key,
    required this.size,
    this.contentType,
    this.metadata = const {},
    this.lastAccessed,
    this.accessCount = 0,
    this.lastModified,
    this.checksum,
  });

  /// The partition the object is in.
  final String partition;

  /// The object's key.
  final String key;

  /// Its size when the snapshot was taken; a repair takes the rest only for a file of
  /// the same size, which is the same object.
  final int size;

  /// Its content type.
  final String? contentType;

  /// The caller's metadata.
  final Map<String, String> metadata;

  /// When it was last read, in microseconds since the epoch.
  final int? lastAccessed;

  /// How many times it was read.
  final int accessCount;

  /// When its bytes were written, in microseconds since the epoch: with [size], which
  /// write of the object this is.
  final int? lastModified;

  /// The CRC-32 of its bytes, if they were summed (`Checksum`).
  final int? checksum;
}

/// A snapshot, as far as a repair needs to look things up in it.
abstract interface class SnapshotLookup {
  /// The record of [key] in [partition] when the snapshot was taken, or null.
  SnapshotRecord? recordOf(String partition, String key);
}
