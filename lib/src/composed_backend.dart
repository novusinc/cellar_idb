import 'dart:async';
import 'dart:typed_data';

import 'package:cellar/cellar.dart' show EvictionOrder;
import 'package:cellar/cellar_lowlevel.dart';

/// The cellar keys that carry the use of an object in its metadata: they are the
/// store's fields, and a copy of an object does not carry them.
const List<String> _useKeys = ['cellar.accessedAt', 'cellar.accessCount'];

/// A [StorageBackend] for **one partition** whose bytes are in a [DataStore] (files, or
/// the browser's OPFS) and whose records, one per object, are in a [FileMetadataStore].
///
/// - **A write puts the bytes down first, and the record is the commit.** The data
///   store's write is atomic, then one transaction writes the record and adds to the
///   partition's total. A crash between leaves a file with no record, which the next
///   [reconcile] removes or adopts.
/// - **A delete is the reverse:** the record and the total go first, then the bytes.
/// - **`head`, `exists` and `list` come from the database** and read no body. Bytes
///   stream from the data store and never pass through the database.
/// - **It is a [UsageSource]:** how many bytes the partition holds is a read of one row,
///   and the objects to evict first are an index scan, so the lifecycle never lists the
///   partition. `Cellar` finds the capability by looking down the partition's stack.
/// - **A read notes a use** in the store, which throttles it itself and never fails the
///   read. That is what the least-recently-used and least-frequently-used orders sort
///   by; there is no need to put an `AccessTrackingBackend` over this backend (one
///   would still work: the store keeps the two keys it writes as fields).
///
/// **Ownership.** It does not own [data] or [metadata]: whoever made them closes them.
/// [dispose] only stops this backend.
///
/// **Keys.** Every key this backend sees begins with [keyPrefix], the one the `Cellar`
/// puts in front of every key, and a question about that prefix is a question about the
/// whole partition, answered from the totals and the indexes.
class ComposedBackend
    with DisposeGuard
    implements
        StorageBackend,
        ImportableBackend,
        MetadataPatchableBackend,
        UsageSource {
  /// A backend for [partition], keeping bytes in [data] and records in [metadata].
  ///
  /// [keyPrefix] is the prefix of every key of the partition, as `Cellar` writes it
  /// (`user/u1/`, or empty): a question about exactly that prefix is the whole
  /// partition. [now] is the clock the uses are noted with. [onError] is told of
  /// what could not be done without failing a caller (a growth listener that threw).
  ComposedBackend({
    required this.partition,
    required this._data,
    required this._metadata,
    this.keyPrefix = '',
    DateTime Function()? now,
    this._onError,
  }) : _now = now ?? DateTime.now;

  /// The partition whose records this backend reads and writes.
  final String partition;

  /// The prefix every key of the partition begins with.
  final String keyPrefix;

  final DataStore _data;
  final FileMetadataStore _metadata;
  final DateTime Function() _now;
  final void Function(Object error, StackTrace stackTrace)? _onError;

  @override
  String get disposeLabel => 'ComposedBackend($partition)';

  // ── Write ──────────────────────────────────────────────────────────────────

  @override
  Future<void> write(
    String key,
    Uint8List bytes, [
    WriteOptions options = const WriteOptions(),
  ]) async {
    checkNotDisposed();
    await _data.write(key, bytes);
    options.onProgress?.call(bytes.length, bytes.length);
    await _commit(key, options.contentType, options.metadata);
  }

  @override
  Future<void> writeStream(
    String key,
    Stream<List<int>> byteStream, [
    WriteOptions options = const WriteOptions(),
  ]) async {
    checkNotDisposed();
    final onProgress = options.onProgress;
    await _data.writeStream(
      key,
      byteStream,
      onProgress: onProgress == null
          ? null
          : (written) => onProgress(written, null),
    );
    await _commit(key, options.contentType, options.metadata);
  }

  @override
  Future<void> importFile(
    String key,
    String path, {
    bool move = false,
    WriteOptions options = const WriteOptions(),
  }) async {
    checkNotDisposed();
    await _data.importFile(key, path, move: move);
    await _commit(key, options.contentType, options.metadata);
  }

  /// Writes the record of the object now at [key], from what the data store says
  /// about its bytes, and tells the growth listeners if the partition grew.
  Future<void> _commit(
    String key,
    String? contentType,
    Map<String, String> callerMetadata,
  ) async {
    final stat = await _data.stat(key);
    if (stat == null) {
      throw WriteError(
        key,
        cause: StateError('the object is gone after it was written'),
      );
    }
    final before = _listeners.isEmpty ? 0 : await _total();
    await _metadata.commit(
      partition,
      ObjectInfo(
        key: key,
        size: stat.size,
        lastModified: stat.modified,
        contentType: contentType,
        metadata: callerMetadata,
      ),
    );
    if (_listeners.isNotEmpty) await _tellGrowth(before);
  }

  // ── Read ───────────────────────────────────────────────────────────────────

  @override
  Stream<List<int>> readStream(String key) {
    checkNotDisposed();
    _noteUse(key);
    return _data.readStream(key);
  }

  @override
  Future<Uint8List> read(String key) async {
    checkNotDisposed();
    final bytes = await _data.read(key);
    _noteUse(key);
    return bytes;
  }

  @override
  Future<Uint8List> readRange(
    String key, {
    required int start,
    required int length,
  }) async {
    checkNotDisposed();
    final bytes = await _data.readRange(key, start: start, length: length);
    _noteUse(key);
    return bytes;
  }

  @override
  Future<MaterializedFile> materialize(
    String key, {
    bool decrypt = true,
    bool exclusive = false,
  }) async {
    checkNotDisposed();
    final file = await _data.materialize(key, exclusive: exclusive);
    _noteUse(key);
    return file;
  }

  /// Notes a use of [key], without waiting for it: a read does not wait for, or fail
  /// on, the record of itself.
  void _noteUse(String key) {
    unawaited(_metadata.noteUse(partition, key, _now()));
  }

  // ── Metadata ───────────────────────────────────────────────────────────────

  @override
  Future<ObjectInfo?> head(String key) {
    checkNotDisposed();
    return _metadata.get(partition, key);
  }

  @override
  Future<bool> exists(String key) async => await head(key) != null;

  @override
  Future<List<ObjectInfo>> list(String prefix) {
    checkNotDisposed();
    return _metadata.list(partition, prefix);
  }

  @override
  Future<void> updateMetadata(
    String key, {
    String? contentType,
    Map<String, String> metadata = const {},
  }) async {
    checkNotDisposed();
    final info = await _metadata.get(partition, key);
    if (info == null) throw FileNotFoundError(key);
    // The caller's metadata and content type are replaced; the use of the object is
    // the store's and stays.
    await _metadata.commit(
      partition,
      ObjectInfo(
        key: key,
        size: info.size,
        lastModified: info.lastModified,
        contentType: contentType,
        metadata: {
          for (final use in _useKeys)
            if (info.metadata.containsKey(use)) use: info.metadata[use]!,
          ...metadata,
        },
      ),
    );
  }

  @override
  Future<void> patchMetadata(String key, Map<String, String?> changes) {
    checkNotDisposed();
    return _metadata.patch(partition, key, changes);
  }

  // ── Delete and copy ────────────────────────────────────────────────────────

  @override
  Future<void> delete(String key) async {
    checkNotDisposed();
    await _metadata.remove(partition, key);
    await _data.delete(key);
  }

  @override
  Future<void> deletePrefix(String prefix) async {
    checkNotDisposed();
    await _metadata.removePrefix(partition, prefix);
    await _data.deletePrefix(prefix);
  }

  @override
  Future<void> copy(String sourceKey, String destKey) async {
    checkNotDisposed();
    final info = await _metadata.get(partition, sourceKey);
    if (info == null) throw FileNotFoundError(sourceKey);
    if (sourceKey == destKey) return;
    await _data.writeStream(destKey, _data.readStream(sourceKey));
    await _commit(destKey, info.contentType, {
      for (final entry in info.metadata.entries)
        if (!_useKeys.contains(entry.key)) entry.key: entry.value,
    });
  }

  @override
  Future<void> dispose() async {
    markDisposed();
    _listeners.clear();
  }

  // ── UsageSource ────────────────────────────────────────────────────────────

  /// Whether [prefix] is the whole partition.
  bool _wholePartition(String prefix) => prefix == keyPrefix;

  @override
  Future<int?> bytesUnder(String prefix) {
    checkNotDisposed();
    return _metadata.totalBytes(
      partition: partition,
      prefix: _wholePartition(prefix) ? '' : prefix,
    );
  }

  @override
  Future<List<ObjectInfo>?> candidates(
    String prefix, {
    required EvictionOrder order,
    int? limit,
    int skip = 0,
  }) {
    checkNotDisposed();
    return _metadata.candidates(
      partitions: {partition},
      prefix: _wholePartition(prefix) ? '' : prefix,
      order: order,
      limit: limit ?? 0x7fffffff - skip,
      skip: skip,
    );
  }

  final List<({String prefix, UsageGrowthListener listener})> _listeners = [];

  @override
  void Function() addGrowthListener(
    String prefix,
    UsageGrowthListener listener,
  ) {
    final entry = (prefix: prefix, listener: listener);
    _listeners.add(entry);
    return () => _listeners.remove(entry);
  }

  /// The bytes the whole partition holds.
  Future<int> _total() => _metadata.totalBytes(partition: partition);

  /// Calls each listener whose prefix holds more than it did before the write.
  Future<void> _tellGrowth(int partitionBefore) async {
    for (final entry in List.of(_listeners)) {
      try {
        if (_wholePartition(entry.prefix)) {
          final bytes = await _total();
          if (bytes > partitionBefore) entry.listener(bytes);
        } else {
          // Another prefix: there is no record of what it held before, so say what it
          // holds now and let the lifecycle decide.
          entry.listener(
            await _metadata.totalBytes(
              partition: partition,
              prefix: entry.prefix,
            ),
          );
        }
      } catch (error, stackTrace) {
        _onError?.call(error, stackTrace);
      }
    }
  }

  @override
  Future<void> reconcile(String prefix) async {
    checkNotDisposed();
    await _metadata.rebuild(
      partition,
      Stream.fromFuture(_data.list('')).expand((entries) => entries),
    );
  }

  @override
  Future<void> forget(String key) async {
    checkNotDisposed();
    await _metadata.remove(partition, key);
  }
}
