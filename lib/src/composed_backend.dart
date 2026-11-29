import 'dart:async';
import 'dart:typed_data';

import 'package:cellar/cellar.dart' show EvictionOrder, validateKey;
import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/src/journal.dart';

/// The cellar keys that carry the use of an object in its metadata: they are the
/// store's fields, and a copy of an object does not carry them.
const List<String> _useKeys = ['cellar.accessedAt', 'cellar.accessCount'];

/// A [StorageBackend] for **one partition** whose bytes are in a [DataStore] (files, or
/// the browser's OPFS) and whose records, one per object, are in a
/// [JournaledMetadataStore].
///
/// **A file and its record are kept in step by the database, not by comparing them.**
/// A file write and a database commit cannot be one atomic step, so the database, which
/// is transactional, is also the journal of what the files owe it:
///
/// 1. New bytes are **staged**: they are in the data store, at no key and in no listing.
/// 2. **One transaction** writes the record, the partition's total and a note that the
///    key's file is owed. A delete removes the record and writes the same note.
/// 3. The file is brought into line with the record as it is now (the staged bytes are
///    renamed over the key, or the file is deleted) and the note is cleared.
///
/// A process killed after step 2 leaves the note, and [open] does step 3 before the
/// backend is used. One killed before step 2 leaves staged bytes that no record names,
/// which [open] discards. So once [open] has returned, every record has its file and
/// every file has its record, whatever killed the last process, and nothing ever lists
/// the partition to find out. Step 3 is "make the file match the record", never "do
/// what was asked then", so repeating it, or doing a stale one late, undoes nothing.
///
/// What this does not cover is the world outside the cache: files removed by the OS or
/// by hand, and a database that was lost. A read that finds no file for a record drops
/// the record (`onLost`); [reconcile] looks at a few records each pass; and `rebuild`
/// on the store recreates the records from a listing when the database is new.
///
/// - **`head`, `exists` and `list` come from the database** and read no body. Bytes
///   stream from the data store and never pass through the database.
/// - **It is a [UsageSource]:** how many bytes the partition holds is a read of one row,
///   and the objects to evict first are an index scan.
/// - **A read notes a use** in the store, which throttles it and never fails the read.
///
/// **Order.** The file operations of one backend run one at a time, in the order they
/// were asked for, each reading the record afresh. Two operations on one key made
/// through *two* backends over the same stores (two tabs) are the caller's to serialize,
/// as cellar's `StorageBackend` contract says of any backend.
///
/// **Ownership.** It does not own its stores: whoever made them closes them.
class ComposedBackend
    with DisposeGuard
    implements
        StorageBackend,
        ImportableBackend,
        MetadataPatchableBackend,
        UsageSource {
  ComposedBackend._({
    required this.partition,
    required this._data,
    required this._metadata,
    required this.keyPrefix,
    required this._staleAfter,
    required this._rebuildPause,
    required this._now,
    this._onError,
    this._onLost,
    this._onRebuilt,
  });

  /// Opens a backend for [partition], keeping bytes in [data] and records in
  /// [metadata], and **finishes what an earlier process left unfinished** before it
  /// returns: the file operations the journal still owes, and staged bytes that no
  /// record names.
  ///
  /// [keyPrefix] is the prefix of every key of the partition, as `Cellar` writes it
  /// (`user/u1/`, or empty): a question about exactly that prefix is the whole
  /// partition.
  ///
  /// [staleAfter] is how old a note or a staged object must be before this backend
  /// takes it for one that nobody is working on. Zero, the default, is right when one
  /// process owns the stores (a phone, a desktop): at open, everything left over is
  /// dead, a rebuild's lease included. Where another tab may be in the middle of a
  /// write, give it a minute; a rebuild another tab holds is then left to it until its
  /// lease runs out.
  ///
  /// **A rebuild, when the database is new.** If the partition's records were never
  /// checked against its files in this database (it was lost and made again), a
  /// rebuild starts **in the background**: `open` does not wait for it, and the backend
  /// is usable at once, because a lookup of an object whose record is not back yet
  /// finds its file and makes the record there and then. The rebuild works in short
  /// pages (a lookup made meanwhile waits about a hundredth of a second), with
  /// [rebuildPause] between them if the application wants it slower still, remembers
  /// how far it got, and takes up from there the next time the application runs. [rebuilt] completes when it is done, and
  /// [onRebuilt] is told.
  ///
  /// **A look for files removed from outside, when it is not.** With [checkOnOpen], the
  /// default, `open` looks at a few of the oldest records ([reconcileSample]) for a file
  /// that is gone, which is what the OS clearing a cache folder while the application
  /// was closed leaves, and starts a rebuild if one is. It costs a read of an index and
  /// a look at [reconcileSample] files. The lifecycle's first timed pass ([reconcile])
  /// comes only after its interval, which a short session never reaches.
  ///
  /// [onError] is told of what failed without failing a caller. [onLost] is told of a
  /// record that was dropped because its file was gone.
  static Future<ComposedBackend> open({
    required String partition,
    required DataStore data,
    required JournaledMetadataStore metadata,
    String keyPrefix = '',
    Duration staleAfter = Duration.zero,
    Duration rebuildPause = Duration.zero,
    bool checkOnOpen = true,
    DateTime Function()? now,
    void Function(Object error, StackTrace stackTrace)? onError,
    void Function(String key)? onLost,
    void Function(RebuildReport report)? onRebuilt,
  }) async {
    final backend = ComposedBackend._(
      partition: partition,
      data: data,
      metadata: metadata,
      keyPrefix: keyPrefix,
      staleAfter: staleAfter,
      rebuildPause: rebuildPause,
      now: now ?? DateTime.now,
      onError: onError,
      onLost: onLost,
      onRebuilt: onRebuilt,
    );
    await backend.recover(olderThan: staleAfter);
    if (!(await metadata.rebuildState(partition)).done) {
      backend._startRebuild();
    } else if (checkOnOpen) {
      await backend._spotCheck();
    }
    return backend;
  }

  /// The partition whose records this backend reads and writes.
  final String partition;

  /// The prefix every key of the partition begins with.
  final String keyPrefix;

  final DataStore _data;
  final JournaledMetadataStore _metadata;
  final Duration _staleAfter;
  final Duration _rebuildPause;
  final DateTime Function() _now;
  final void Function(Object error, StackTrace stackTrace)? _onError;
  final void Function(String key)? _onLost;
  final void Function(RebuildReport report)? _onRebuilt;

  // ── A rebuild in the background ────────────────────────────────────────────

  /// Whether the partition's records are still being brought back: a lookup that
  /// finds none looks for the file.
  bool _rebuildPending = false;
  Future<RebuildReport?>? _rebuilding;

  /// When another connection holds the rebuild: the time to look again.
  Timer? _rebuildRetry;

  /// Completes when the rebuild that is running here has finished, with what the whole
  /// rebuild did; at once, with null, when none is running here. A rebuild that fails,
  /// is stopped by [dispose], or is run by another connection, completes with null,
  /// and is taken up again later.
  Future<RebuildReport?> get rebuilt => _rebuilding ?? Future.value();

  /// How many times one start of the rebuild begins again after being marked needed
  /// while it ran, before it leaves the rest to the next pass.
  static const int _rebuildRestarts = 3;

  /// Starts the partition's rebuild, or does nothing when it is running here.
  void _startRebuild() {
    if (_rebuilding != null || isDisposed) return;
    _rebuildRetry?.cancel();
    _rebuildRetry = null;
    _rebuildPending = true;
    _rebuilding = () async {
      try {
        for (var run = 0; run <= _rebuildRestarts && !isDisposed; run++) {
          // Pending now, so the listing is taken after it became so: whatever the
          // cache changes from here on is noted, and left alone by the rebuild.
          // With no grace, one process owns the stores (see open): a lease left
          // from before is a dead process's, and is taken.
          final takeOver = _staleAfter == Duration.zero;
          var state = await _metadata.rebuildState(partition);
          if (!state.done && (takeOver || !state.heldElsewhere)) {
            await _metadata.rebuild(
              partition,
              _listing(),
              pause: _rebuildPause,
              takeOver: takeOver,
              stop: () => isDisposed,
            );
            state = await _metadata.rebuildState(partition);
          }
          if (state.done) {
            _rebuildPending = false;
            _onRebuilt?.call(state.soFar);
            return state.soFar;
          }
          if (isDisposed) return null;
          if (state.heldElsewhere) {
            // Another tab or process runs it. Look again once its lease could have run
            // out: it may have finished, or died.
            _rebuildRetry = Timer(rebuildLease, _startRebuild);
            return null;
          }
          // Marked needed again while it ran: again, with a new listing.
        }
        return null;
      } catch (error, stackTrace) {
        // It stays pending: the next timed pass, or the next open, takes it up.
        _onError?.call(error, stackTrace);
        return null;
      } finally {
        _rebuilding = null;
      }
    }();
  }

  /// The files of the partition, in the order of the keys (the order the records are
  /// read in), **listed when the stream is listened to**: the store listens once it has
  /// taken the rebuild, so the listing is from after the rebuild it is for was marked,
  /// and a mark that comes later is seen at the next page.
  Stream<DataEntry> _listing() async* {
    final files = await _data.list('')
      ..sort((a, b) => a.key.compareTo(b.key));
    yield* Stream.fromIterable(files);
  }

  @override
  String get disposeLabel => 'ComposedBackend($partition)';

  // ── The file side: one operation at a time ─────────────────────────────────

  /// The end of the queue of file operations.
  Future<void> _queue = Future.value();

  /// The keys, and prefixes, with a file operation waiting or running, and how many.
  final Map<String, int> _busyKeys = {};
  final List<String> _busyPrefixes = [];

  /// Keys whose file operation failed (a disk error), with the notes that are still
  /// owed for them: their record is committed, so the next read tries again first.
  final Map<String, List<int>> _unsettled = {};

  /// The staged objects this backend is in the middle of committing: never swept.
  final Set<String> _committing = {};

  /// Notes whose files are in line, to be cleared together.
  final List<int> _settled = [];
  Timer? _clearTimer;

  /// Runs [body] after every file operation asked for before it.
  Future<T> _inOrder<T>(Future<T> Function() body) {
    final result = _queue.then((_) => body());
    _queue = result.then<void>((_) {}, onError: (Object _) {});
    return result;
  }

  /// Makes the file at [key] what its record says, as the record is now: the staged
  /// bytes it names are renamed over the key, or, with no record, the file is deleted.
  /// Returns the staged object the record names, if any.
  Future<String?> _settle(String key) async {
    final entry = await _metadata.entry(partition, key);
    if (entry == null) {
      await _data.delete(key);
      return null;
    }
    final staged = entry.staged;
    // False when it was promoted already: the key holds it.
    if (staged != null) await _data.promote(staged, key);
    return staged;
  }

  /// Makes the files under [prefix] what the records say: files with no record are
  /// deleted, and staged bytes a record names are promoted.
  Future<void> _settlePrefix(String prefix) async {
    final records = await _metadata.stagedUnder(partition, prefix);
    if (records.isEmpty) {
      // Nothing is left under the prefix: the whole subtree goes at once. A write that
      // commits after this read waits its turn behind this operation, and its bytes
      // are staged, which a delete of objects does not touch.
      await _data.deletePrefix(prefix);
      return;
    }
    // The files are listed first and the records read after: a file that is listed has
    // had its record since before the listing, unless the record was removed.
    final files = await _data.list(prefix);
    final current = await _metadata.stagedUnder(partition, prefix);
    for (final file in files) {
      if (!current.containsKey(file.key)) await _data.delete(file.key);
    }
    for (final record in current.entries) {
      final staged = record.value;
      if (staged != null) await _data.promote(staged, record.key);
    }
  }

  /// Does the file operation the note [note] is for, in its turn, and marks the note
  /// to be cleared. While it waits or runs, a read of the key waits for it. Returns the
  /// staged object the key's record names afterwards, if any.
  Future<String?> _afterCommit({String? key, String? prefix, int? note}) async {
    if (key != null) {
      _busyKeys[key] = (_busyKeys[key] ?? 0) + 1;
    } else {
      _busyPrefixes.add(prefix!);
    }
    try {
      final String? staged;
      if (key != null) {
        staged = await _inOrder(() => _settle(key));
        // Whatever failed for this key before is done now too.
        _unsettled.remove(key)?.forEach(_clearLater);
      } else {
        staged = null;
        await _inOrder(() => _settlePrefix(prefix!));
      }
      if (note != null) _clearLater(note);
      return staged;
    } catch (_) {
      // The note stays owed. A read of the key tries again, and so does the next open.
      if (key != null && note != null) {
        _unsettled.putIfAbsent(key, () => []).add(note);
      }
      rethrow;
    } finally {
      if (key != null) {
        final left = _busyKeys[key]! - 1;
        if (left == 0) {
          _busyKeys.remove(key);
        } else {
          _busyKeys[key] = left;
        }
      } else {
        _busyPrefixes.remove(prefix);
      }
    }
  }

  /// Waits until no file operation is waiting or running for [key], and does again
  /// one that failed.
  Future<void> _ready(String key) async {
    while (_busyKeys.containsKey(key) || _busyPrefixes.any(key.startsWith)) {
      await _queue;
    }
    if (_unsettled.containsKey(key)) await _afterCommit(key: key);
  }

  /// Clears [note] with the others that settle in the next moments: one small
  /// transaction for many, not one each.
  void _clearLater(int note) {
    _settled.add(note);
    _clearTimer ??= Timer(const Duration(seconds: 1), () {
      _clearTimer = null;
      unawaited(_clearSettled());
    });
  }

  Future<void> _clearSettled() async {
    if (_settled.isEmpty) return;
    final notes = List.of(_settled);
    _settled.clear();
    try {
      await _metadata.clearOperations(notes);
    } catch (error, stackTrace) {
      // They stay, and are done again at the next open, which changes nothing.
      _onError?.call(error, stackTrace);
    }
  }

  /// Finishes what was left unfinished: every file operation the journal owes that is
  /// older than [olderThan], then every staged object older than that which no record
  /// is waiting for. [open] runs it; it is safe to run at any time.
  Future<void> recover({Duration olderThan = Duration.zero}) async {
    checkNotDisposed();
    final before = _now().subtract(olderThan);
    final owed = await _metadata.owedOperations(
      partition,
      before: olderThan == Duration.zero ? null : before,
    );
    for (final operation in owed) {
      await _afterCommit(
        key: operation.key,
        prefix: operation.prefix,
        note: operation.id,
      );
    }
    await _clearSettled();
    // What is still staged now has no note. Nearly always it was never committed (a
    // kill in the middle of a write), or was replaced before it was promoted, and
    // nothing names it. But a record may name it all the same: a rename is not on the
    // disk the moment it returns, and a power cut can undo one whose note was already
    // cleared. So the records are asked before anything is thrown away.
    final left = [
      for (final staged in await _data.listStaged())
        if (!_committing.contains(staged.id) &&
            (olderThan == Duration.zero || !staged.modified.isAfter(before)))
          staged.id,
    ];
    if (left.isEmpty) return;
    final named = await _metadata.keysNamingStaged(partition, left.toSet());
    for (final id in left) {
      try {
        final key = named[id];
        if (key != null) {
          await _afterCommit(key: key);
        } else {
          await _data.discardStaged(id);
        }
      } catch (error, stackTrace) {
        // One that a writer still holds open cannot be removed, and is not ours.
        _onError?.call(error, stackTrace);
      }
    }
  }

  // ── Write ──────────────────────────────────────────────────────────────────

  @override
  Future<void> write(
    String key,
    Uint8List bytes, [
    WriteOptions options = const WriteOptions(),
  ]) async {
    checkNotDisposed();
    validateKey(key);
    final staged = await _stage(() => _data.stageBytes(bytes));
    options.onProgress?.call(bytes.length, bytes.length);
    await _commit(key, staged, options.contentType, options.metadata);
  }

  @override
  Future<void> writeStream(
    String key,
    Stream<List<int>> byteStream, [
    WriteOptions options = const WriteOptions(),
  ]) async {
    checkNotDisposed();
    validateKey(key);
    final onProgress = options.onProgress;
    final staged = await _stage(
      () => _data.stage(
        byteStream,
        onProgress: onProgress == null
            ? null
            : (written) => onProgress(written, null),
      ),
    );
    await _commit(key, staged, options.contentType, options.metadata);
  }

  @override
  Future<void> importFile(
    String key,
    String path, {
    bool move = false,
    WriteOptions options = const WriteOptions(),
  }) async {
    checkNotDisposed();
    validateKey(key);
    final staged = await _stage(() => _data.stageFile(path, move: move));
    await _commit(
      key,
      staged,
      options.contentType,
      options.metadata,
      // A file that was moved in goes back where it was if its record cannot be
      // written: it may be the only copy.
      giveBackTo: move ? path : null,
    );
  }

  /// Stages bytes, and marks them as this backend's own until they are committed.
  Future<StagedObject> _stage(Future<StagedObject> Function() stage) async {
    final staged = await stage();
    _committing.add(staged.id);
    return staged;
  }

  /// Commits the record of [staged] as the object at [key], then puts the bytes there.
  Future<void> _commit(
    String key,
    StagedObject staged,
    String? contentType,
    Map<String, String> callerMetadata, {
    String? giveBackTo,
  }) async {
    try {
      final before = _listeners.isEmpty ? 0 : await _total();
      final int note;
      try {
        note = await _metadata.commitStaged(
          partition,
          ObjectInfo(
            key: key,
            size: staged.size,
            lastModified: staged.modified,
            contentType: contentType,
            metadata: callerMetadata,
          ),
          staged: staged.id,
        );
      } catch (_) {
        // No record names the bytes: they are not an object, and never were.
        if (giveBackTo != null) {
          await _data.returnStaged(staged.id, giveBackTo);
        } else {
          await _data.discardStaged(staged.id);
        }
        rethrow;
      }
      final current = await _afterCommit(key: key, note: note);
      // Another write, or a delete, of the key was committed before these bytes
      // were put there: the record names other bytes, and these are nobody's.
      if (current != staged.id) await _data.discardStaged(staged.id);
      if (_listeners.isNotEmpty) await _tellGrowth(before);
    } finally {
      _committing.remove(staged.id);
    }
  }

  // ── Read ───────────────────────────────────────────────────────────────────

  @override
  Stream<List<int>> readStream(String key) async* {
    checkNotDisposed();
    await _ready(key);
    try {
      // Not `yield*`: that hands the stream's error to the listener without this
      // function ever seeing it.
      await for (final chunk in _data.readStream(key)) {
        yield chunk;
      }
    } on FileNotFoundError {
      await _dropIfLost(key);
      rethrow;
    }
    _noteUse(key);
  }

  @override
  Future<Uint8List> read(String key) => _reading(key, () => _data.read(key));

  @override
  Future<Uint8List> readRange(
    String key, {
    required int start,
    required int length,
  }) => _reading(key, () => _data.readRange(key, start: start, length: length));

  @override
  Future<MaterializedFile> materialize(
    String key, {
    bool decrypt = true,
    bool exclusive = false,
  }) => _reading(key, () => _data.materialize(key, exclusive: exclusive));

  /// Reads [key] with [read] once its file is in line, notes the use, and, when the
  /// file is not there, drops a record that says it is.
  Future<T> _reading<T>(String key, Future<T> Function() read) async {
    checkNotDisposed();
    await _ready(key);
    final T result;
    try {
      result = await read();
    } on FileNotFoundError {
      await _dropIfLost(key);
      rethrow;
    }
    _noteUse(key);
    return result;
  }

  /// A read found no file at [key]. If a record still says there is one, and nothing is
  /// owed for the key, the file was removed from outside: the record is dropped, so the
  /// cache stops offering what it does not have.
  Future<void> _dropIfLost(String key) async {
    try {
      final lost = await _inOrder(() async {
        final entry = await _metadata.entry(partition, key);
        if (entry == null) return false;
        if (await _data.exists(key)) return false;
        final staged = entry.staged;
        if (staged != null) {
          // Its bytes may still be staged: put them where they belong instead.
          // (A statement of its own, not `staged != null && await …`: see `adopt`.)
          final waiting = await _data.isStaged(staged);
          if (waiting) {
            await _data.promote(staged, key);
            return false;
          }
        }
        await _metadata.remove(partition, key);
        return true;
      });
      if (lost) _onLost?.call(key);
    } catch (error, stackTrace) {
      _onError?.call(error, stackTrace);
    }
  }

  /// Notes a use of [key], without waiting for it: a read does not wait for, or fail
  /// on, the record of itself.
  void _noteUse(String key) {
    unawaited(_metadata.noteUse(partition, key, _now()));
  }

  // ── Metadata ───────────────────────────────────────────────────────────────

  @override
  Future<ObjectInfo?> head(String key) async {
    checkNotDisposed();
    final info = await _metadata.get(partition, key);
    if (info != null || !_rebuildPending) return info;
    // No record, and the rebuild has not finished: the record may be one that was
    // lost with the database. If the file is there, its record is made now, and the
    // caller is not told that an object it has is missing.
    final file = await _data.stat(key);
    if (file == null) return null;
    await _metadata.adopt(partition, file);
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
    await _bringBack(key);
    return _metadata.replaceMetadata(
      partition,
      key,
      contentType: contentType,
      metadata: metadata,
    );
  }

  @override
  Future<void> patchMetadata(String key, Map<String, String?> changes) async {
    checkNotDisposed();
    await _bringBack(key);
    return _metadata.patch(partition, key, changes);
  }

  /// While the rebuild is pending, makes the record of [key] now if its file is there
  /// and its record is not back yet, for an operation that changes the record.
  Future<void> _bringBack(String key) async {
    if (_rebuildPending) await head(key);
  }

  // ── Delete and copy ────────────────────────────────────────────────────────

  @override
  Future<void> delete(String key) async {
    checkNotDisposed();
    final note = await _metadata.removeLogged(partition, key);
    await _afterCommit(key: key, note: note);
  }

  @override
  Future<void> deletePrefix(String prefix) async {
    checkNotDisposed();
    final note = await _metadata.removePrefixLogged(partition, prefix);
    await _afterCommit(prefix: prefix, note: note);
  }

  @override
  Future<void> copy(String sourceKey, String destKey) async {
    checkNotDisposed();
    validateKey(destKey);
    // A lookup, which finds the source while the rebuild has not brought its record
    // back yet.
    final info = await head(sourceKey);
    if (info == null) throw FileNotFoundError(sourceKey);
    if (sourceKey == destKey) return;
    await _ready(sourceKey);
    final staged = await _stage(() => _data.stage(_data.readStream(sourceKey)));
    await _commit(destKey, staged, info.contentType, {
      for (final entry in info.metadata.entries)
        if (!_useKeys.contains(entry.key)) entry.key: entry.value,
    });
  }

  /// Clears the notes of the operations that have finished, now and not in a moment:
  /// for when the application is about to pause or close. A note that is not cleared
  /// costs nothing but a repeat of its operation at the next open.
  Future<void> flush() async {
    checkNotDisposed();
    _clearTimer?.cancel();
    _clearTimer = null;
    await _queue;
    await _clearSettled();
  }

  /// Stops this backend: it waits for the file operations in hand and clears their
  /// notes. The stores are not closed.
  @override
  Future<void> dispose() async {
    if (isDisposed) return;
    markDisposed();
    _listeners.clear();
    _clearTimer?.cancel();
    _clearTimer = null;
    _rebuildRetry?.cancel();
    _rebuildRetry = null;
    // A rebuild stops at its next page, and has written down where.
    await _rebuilding;
    await _queue;
    await _clearSettled();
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

  /// How many records [reconcile], and [open], look at, to notice files that were
  /// removed from outside.
  static const int reconcileSample = 16;

  /// Called by the lifecycle before each timed pass. The journal keeps the files and
  /// the records in step, so there is nothing to compare; this does what only time
  /// reveals. It finishes what a process that died (another tab) left owed for more
  /// than a minute, and it looks at a few of the oldest records for files that were
  /// removed from outside (the OS clearing a cache folder) ([_spotCheck]). It also takes
  /// up a rebuild that was cut short or failed.
  @override
  Future<void> reconcile(String prefix) async {
    checkNotDisposed();
    final grace = _staleAfter > const Duration(minutes: 1)
        ? _staleAfter
        : const Duration(minutes: 1);
    await recover(olderThan: grace);
    await _spotCheck();
    // Taken up here too when an earlier run was cut short or failed.
    final state = await _metadata.rebuildState(partition);
    if (!state.done) _startRebuild();
  }

  /// Looks at the [reconcileSample] oldest records for a file that is gone. If one is,
  /// it drops that record, and since such a purge rarely takes one file, it marks the
  /// partition's rebuild needed and starts it in the background ([rebuilt]). Never
  /// throws: what fails is told to `onError`, and the next pass looks again.
  Future<void> _spotCheck() async {
    try {
      final sample = await _metadata.candidates(
        partitions: {partition},
        order: EvictionOrder.oldestWritten,
        limit: reconcileSample,
      );
      var lost = false;
      for (final info in sample) {
        if (_busyKeys.containsKey(info.key)) continue;
        if (await _data.exists(info.key)) continue;
        await _dropIfLost(info.key);
        lost = true;
      }
      if (!lost) return;
      // Marked before the listing is taken (see markRebuildNeeded).
      await _metadata.markRebuildNeeded(partition);
      _startRebuild();
    } catch (error, stackTrace) {
      _onError?.call(error, stackTrace);
    }
  }

  @override
  Future<void> forget(String key) async {
    checkNotDisposed();
    await _metadata.remove(partition, key);
  }
}
