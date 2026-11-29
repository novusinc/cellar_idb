import 'dart:async';

import 'package:cellar/cellar.dart' show EvictionOrder;
import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/src/journal.dart';
import 'package:cellar_idb/src/snapshot_lookup.dart';
import 'package:idb_shim/idb_shim.dart';

/// The key of the metadata the store keeps as fields, when it was last read.
const String _accessedAtKey = 'cellar.accessedAt';

/// The key of the metadata the store keeps as fields, how many times it was read.
const String _accessCountKey = 'cellar.accessCount';

/// The largest integer a browser keeps exactly: the end of every range below.
const int _maxInt = 9007199254740991;

/// A [FileMetadataStore] in an IndexedDB database, through `idb_shim`: the browser's
/// IndexedDB on the web, SQLite on the VM and on devices (`idb_sqflite`), sembast in
/// memory in tests.
///
/// **Layout.** Three object stores. `records` holds one record per object under the key
/// `[partition, key]`, with four indexes, each led by the partition so that every order
/// is a range over one partition: `byModified` (`lastModified`, oldest written),
/// `byUsed` (`lastUsed`, least recently used), `byCount` (`accessCount` then
/// `lastUsed`, least frequently used) and `bySize` (`size`). `totals` holds one row per
/// partition, `{bytes, count}`, changed in the same transaction as the record, so "how
/// many bytes" is a read of one row and never a count or a sum. `operations` holds the
/// file operations that are owed (see [JournaledMetadataStore]): a row is written in
/// the transaction that changes a record and cleared when the file has caught up, so it
/// is nearly always empty.
///
/// **Times are whole microseconds** since the epoch, as numbers, not dates.
///
/// **The two fields of use.** A record keeps when it was last read (`lastAccessed`),
/// how many times (`accessCount`) and, for the order of use, the later of that and the
/// time it was written (`lastUsed`). They are shown to a caller in an [ObjectInfo] as
/// `cellar.accessedAt` and `cellar.accessCount`, which is what cellar's
/// `EvictionPolicy` reads, and the same two keys in the metadata of a [commit] or a
/// [patch] set the fields, so an `AccessTrackingBackend` over a backend built on this
/// store keeps working.
class IdbFileMetadataStore implements JournaledMetadataStore {
  /// A store over [database], which was opened at [schemaVersion] with
  /// [createSchema].
  ///
  /// [useWindow] is how long [noteUse] ignores a second use of one object: a screen that
  /// shows an image a hundred times writes it once. [rebuildGrace] is how recently a
  /// file or a record must have been written for [rebuild] to leave it alone, since a
  /// write in progress has the one and not yet the other. [onError] is told of a use
  /// that could not be recorded, which never reaches the reader.
  IdbFileMetadataStore(
    this._database, {
    DateTime Function()? now,
    this._useWindow = const Duration(minutes: 1),
    this._rebuildGrace = const Duration(minutes: 1),
    this._onError,
  }) : _now = now ?? DateTime.now;

  /// The version of the database layout. A new index or store is a new version,
  /// created in [createSchema], which the database runs by itself on the first open at
  /// the higher version and which keeps every record.
  static const int schemaVersion = 1;

  /// The object store of the records.
  static const String recordsStore = 'records';

  /// The object store of the totals, one row per partition.
  static const String totalsStore = 'totals';

  /// The object store of the file operations that are owed.
  static const String operationsStore = 'operations';

  /// The index of the order of writing: `[partition, lastModified]`.
  static const String byModified = 'byModified';

  /// The index of the order of use: `[partition, lastUsed]`.
  static const String byUsed = 'byUsed';

  /// The index of the order of frequency: `[partition, accessCount, lastUsed]`.
  static const String byCount = 'byCount';

  /// The index of size: `[partition, size]`.
  static const String bySize = 'bySize';

  /// Opens [name] on [factory] at [schemaVersion], creating the layout the first time.
  static Future<IdbFileMetadataStore> open(
    IdbFactory factory,
    String name, {
    DateTime Function()? now,
    Duration useWindow = const Duration(minutes: 1),
    Duration rebuildGrace = const Duration(minutes: 1),
    void Function(Object error, StackTrace stackTrace)? onError,
  }) async {
    final database = await factory.open(
      name,
      version: schemaVersion,
      onUpgradeNeeded: createSchema,
    );
    return IdbFileMetadataStore(
      database,
      now: now,
      useWindow: useWindow,
      rebuildGrace: rebuildGrace,
      onError: onError,
    );
  }

  /// Creates what [schemaVersion] needs. Pass it as `onUpgradeNeeded` when opening the
  /// database yourself; the layout of a later version adds to what is there and does
  /// not drop it.
  static void createSchema(VersionChangeEvent event) {
    final database = event.database;
    if (event.oldVersion < 1) {
      final records = database.createObjectStore(
        recordsStore,
        keyPath: ['partition', 'key'],
      );
      records.createIndex(byModified, ['partition', 'lastModified']);
      records.createIndex(byUsed, ['partition', 'lastUsed']);
      records.createIndex(byCount, ['partition', 'accessCount', 'lastUsed']);
      records.createIndex(bySize, ['partition', 'size']);
      database.createObjectStore(totalsStore, keyPath: 'partition');
      database.createObjectStore(
        operationsStore,
        keyPath: 'id',
        autoIncrement: true,
      );
    }
  }

  final Database _database;
  final DateTime Function() _now;
  final Duration _useWindow;
  final Duration _rebuildGrace;
  final void Function(Object error, StackTrace stackTrace)? _onError;

  /// When each object's last use was written, for the throttle of [noteUse].
  final Map<String, DateTime> _lastNoted = {};

  /// Where a rebuild finds the latest snapshot, if there is one: what a record holds
  /// that is not in the bytes (content type, caller metadata, use) is taken from it for
  /// a file whose record was lost. Set by whoever keeps snapshots.
  Future<SnapshotLookup?> Function()? snapshotSource;

  /// The database underneath, for a package that shares its connection.
  Database get database => _database;

  /// Closes the database. Using the store afterwards fails.
  Future<void> close() async {
    _database.close();
  }

  /// The number of records in [partition], from its totals row.
  Future<int> count(String partition) async {
    final txn = _database.transaction(totalsStore, idbModeReadOnly);
    final row = await txn.objectStore(totalsStore).getObject(partition);
    await txn.completed;
    return row == null ? 0 : (row as Map)['count'] as int;
  }

  /// Every record, a page at a time in the order of the primary key, as the maps
  /// they are stored as: what a snapshot is made of. Each page is its own
  /// transaction, so a writer is never kept waiting for the whole export.
  Stream<List<Map<String, Object?>>> exportRecords({
    int pageSize = 1000,
  }) async* {
    Object? after;
    while (true) {
      final txn = _database.transaction(recordsStore, idbModeReadOnly);
      final rows = await txn
          .objectStore(recordsStore)
          .getAll(
            after == null ? null : KeyRange.lowerBound(after, true),
            pageSize,
          );
      await txn.completed;
      if (rows.isEmpty) return;
      final page = [for (final row in rows) _asMap(row)];
      yield page;
      if (page.length < pageSize) return;
      after = [page.last['partition'], page.last['key']];
    }
  }

  /// Looks for what a damaged database would show, cheaply (no record is read but a
  /// sample): the number of records is the sum of the totals' counts, no total is
  /// negative, and a sample of records decodes. Returns what is wrong, or nothing.
  ///
  /// Wrong totals are put right by a rebuild, which is what a caller does with a
  /// non-empty answer.
  Future<List<String>> check({int sample = 200}) async {
    final problems = <String>[];
    final txn = _database.transaction([
      recordsStore,
      totalsStore,
    ], idbModeReadOnly);
    final records = txn.objectStore(recordsStore);
    final recordCount = await records.count();
    var counted = 0;
    for (final row in await txn.objectStore(totalsStore).getAll()) {
      final totals = _asMap(row);
      final count = totals['count'];
      final bytes = totals['bytes'];
      if (count is! int || bytes is! int || count < 0 || bytes < 0) {
        problems.add('the totals of ${totals['partition']} are $totals');
      } else {
        counted += count;
      }
    }
    if (counted != recordCount) {
      problems.add('$recordCount records, and the totals count $counted');
    }
    try {
      for (final row in await records.getAll(null, sample)) {
        _toInfo(_asMap(row));
      }
    } catch (error) {
      problems.add('a record does not decode: $error');
    }
    await txn.completed;
    return problems;
  }

  // ── Records ────────────────────────────────────────────────────────────────

  @override
  Future<ObjectInfo?> get(String partition, String key) async {
    final txn = _database.transaction(recordsStore, idbModeReadOnly);
    final raw = await txn.objectStore(recordsStore).getObject([partition, key]);
    await txn.completed;
    return raw == null ? null : _toInfo(_asMap(raw));
  }

  @override
  Future<List<ObjectInfo>> list(String partition, String prefix) async {
    final txn = _database.transaction(recordsStore, idbModeReadOnly);
    final rows = await txn
        .objectStore(recordsStore)
        .getAll(_prefixRange(partition, prefix));
    await txn.completed;
    return [for (final row in rows) _toInfo(_asMap(row))];
  }

  @override
  Future<void> commit(String partition, ObjectInfo info) async {
    final txn = _database.transaction([
      recordsStore,
      totalsStore,
    ], idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    final previous = await records.getObject([partition, info.key]);
    await records.put(_toRecord(partition, info));
    await _addToTotals(
      txn,
      partition,
      bytes:
          info.size - (previous == null ? 0 : _asMap(previous)['size'] as int),
      count: previous == null ? 1 : 0,
    );
    await txn.completed;
  }

  @override
  Future<void> remove(String partition, String key) async {
    final txn = _database.transaction([
      recordsStore,
      totalsStore,
    ], idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    final previous = await records.getObject([partition, key]);
    if (previous != null) {
      await records.delete([partition, key]);
      await _addToTotals(
        txn,
        partition,
        bytes: -(_asMap(previous)['size'] as int),
        count: -1,
      );
    }
    await txn.completed;
  }

  @override
  Future<void> removePrefix(String partition, String prefix) async {
    final txn = _database.transaction([
      recordsStore,
      totalsStore,
    ], idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    final range = _prefixRange(partition, prefix);
    final gone = await records.getAll(range);
    if (gone.isNotEmpty) {
      await records.delete(range);
      var bytes = 0;
      for (final row in gone) {
        bytes += _asMap(row)['size'] as int;
      }
      await _addToTotals(txn, partition, bytes: -bytes, count: -gone.length);
    }
    await txn.completed;
  }

  @override
  Future<void> patch(
    String partition,
    String key,
    Map<String, String?> changes,
  ) async {
    final txn = _database.transaction(recordsStore, idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    final raw = await records.getObject([partition, key]);
    if (raw == null) {
      await txn.completed;
      throw FileNotFoundError(key);
    }
    final record = Map<String, Object?>.of(_asMap(raw));
    final metadata = _metadataOf(record);
    var accessedAt = record['lastAccessed'] as int?;
    var accessCount = record['accessCount']! as int;
    for (final change in changes.entries) {
      final value = change.value;
      switch (change.key) {
        case _accessedAtKey:
          accessedAt = value == null ? null : int.tryParse(value);
        case _accessCountKey:
          accessCount = value == null ? 0 : (int.tryParse(value) ?? 0);
        default:
          if (value == null) {
            metadata.remove(change.key);
          } else {
            metadata[change.key] = value;
          }
      }
    }
    record['metadata'] = metadata;
    _setUse(record, accessedAt, accessCount);
    await records.put(record);
    await txn.completed;
  }

  // ── The journal of file operations ─────────────────────────────────────────

  @override
  Future<int> commitStaged(
    String partition,
    ObjectInfo info, {
    required String staged,
  }) async {
    final txn = _database.transaction([
      recordsStore,
      totalsStore,
      operationsStore,
    ], idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    final previous = await records.getObject([partition, info.key]);
    await records.put(_toRecord(partition, info, staged: staged));
    await _addToTotals(
      txn,
      partition,
      bytes:
          info.size - (previous == null ? 0 : _asMap(previous)['size'] as int),
      count: previous == null ? 1 : 0,
    );
    final id = await _note(txn, partition, key: info.key);
    await txn.completed;
    return id;
  }

  @override
  Future<int?> removeLogged(String partition, String key) async {
    final txn = _database.transaction([
      recordsStore,
      totalsStore,
      operationsStore,
    ], idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    final previous = await records.getObject([partition, key]);
    int? id;
    if (previous != null) {
      await records.delete([partition, key]);
      await _addToTotals(
        txn,
        partition,
        bytes: -(_asMap(previous)['size'] as int),
        count: -1,
      );
      id = await _note(txn, partition, key: key);
    }
    await txn.completed;
    return id;
  }

  @override
  Future<int?> removePrefixLogged(String partition, String prefix) async {
    final txn = _database.transaction([
      recordsStore,
      totalsStore,
      operationsStore,
    ], idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    final range = _prefixRange(partition, prefix);
    final gone = await records.getAll(range);
    int? id;
    if (gone.isNotEmpty) {
      await records.delete(range);
      var bytes = 0;
      for (final row in gone) {
        bytes += _asMap(row)['size'] as int;
      }
      await _addToTotals(txn, partition, bytes: -bytes, count: -gone.length);
      id = await _note(txn, partition, prefix: prefix);
    }
    await txn.completed;
    return id;
  }

  /// Writes the note that the file of [key], or the files under [prefix], are owed,
  /// inside [txn].
  Future<int> _note(
    Transaction txn,
    String partition, {
    String? key,
    String? prefix,
  }) async {
    final id = await txn.objectStore(operationsStore).add({
      'partition': partition,
      'key': ?key,
      'prefix': ?prefix,
      'at': _now().toUtc().microsecondsSinceEpoch,
    });
    return id as int;
  }

  @override
  Future<JournalEntry?> entry(String partition, String key) async {
    final txn = _database.transaction(recordsStore, idbModeReadOnly);
    final raw = await txn.objectStore(recordsStore).getObject([partition, key]);
    await txn.completed;
    if (raw == null) return null;
    final record = _asMap(raw);
    return JournalEntry(_toInfo(record), record['staged'] as String?);
  }

  @override
  Future<Map<String, String?>> stagedUnder(
    String partition,
    String prefix,
  ) async {
    final txn = _database.transaction(recordsStore, idbModeReadOnly);
    final rows = await txn
        .objectStore(recordsStore)
        .getAll(_prefixRange(partition, prefix));
    await txn.completed;
    return {
      for (final row in rows.map(_asMap))
        row['key']! as String: row['staged'] as String?,
    };
  }

  @override
  Future<void> replaceMetadata(
    String partition,
    String key, {
    String? contentType,
    Map<String, String> metadata = const {},
  }) async {
    final txn = _database.transaction(recordsStore, idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    final raw = await records.getObject([partition, key]);
    if (raw == null) {
      await txn.completed;
      throw FileNotFoundError(key);
    }
    final record = Map<String, Object?>.of(_asMap(raw));
    if (contentType == null) {
      record.remove('contentType');
    } else {
      record['contentType'] = contentType;
    }
    record['metadata'] = {
      for (final entry in metadata.entries)
        if (entry.key != _accessedAtKey && entry.key != _accessCountKey)
          entry.key: entry.value,
    };
    await records.put(record);
    await txn.completed;
  }

  @override
  Future<List<OwedOperation>> owedOperations(
    String partition, {
    DateTime? before,
  }) async {
    final txn = _database.transaction(operationsStore, idbModeReadOnly);
    final rows = await txn.objectStore(operationsStore).getAll();
    await txn.completed;
    final cutoff = before?.toUtc().microsecondsSinceEpoch;
    return [
      for (final row in rows.map(_asMap))
        if (row['partition'] == partition &&
            (cutoff == null || (row['at']! as int) < cutoff))
          _toOperation(row),
    ];
  }

  @override
  Future<bool> isOwed(String partition, String key) async {
    final txn = _database.transaction(operationsStore, idbModeReadOnly);
    final rows = await txn.objectStore(operationsStore).getAll();
    await txn.completed;
    return _owes(rows, partition, key);
  }

  /// Whether one of the notes [rows] is about [key] of [partition].
  bool _owes(List<Object?> rows, String partition, String key) {
    for (final row in rows.map(_asMap)) {
      if (row['partition'] != partition) continue;
      final prefix = row['prefix'] as String?;
      if (row['key'] == key || (prefix != null && key.startsWith(prefix))) {
        return true;
      }
    }
    return false;
  }

  @override
  Future<void> clearOperations(Iterable<int> ids) async {
    if (ids.isEmpty) return;
    final sorted = ids.toList()..sort();
    final txn = _database.transaction(operationsStore, idbModeReadWrite);
    final operations = txn.objectStore(operationsStore);
    // Notes are numbered as they are written, so those of a burst are a run of
    // numbers, which goes in one delete and not one each.
    var from = 0;
    for (var i = 1; i <= sorted.length; i++) {
      if (i < sorted.length && sorted[i] == sorted[i - 1] + 1) continue;
      await operations.delete(
        i - from == 1
            ? sorted[from]
            : KeyRange.bound(sorted[from], sorted[i - 1]),
      );
      from = i;
    }
    await txn.completed;
  }

  OwedOperation _toOperation(Map<String, Object?> row) => OwedOperation(
    id: row['id']! as int,
    partition: row['partition']! as String,
    key: row['key'] as String?,
    prefix: row['prefix'] as String?,
    at: DateTime.fromMicrosecondsSinceEpoch(row['at']! as int, isUtc: true),
  );

  // ── What eviction needs ────────────────────────────────────────────────────

  @override
  Future<int> totalBytes({String? partition, String prefix = ''}) async {
    if (prefix.isEmpty) {
      final txn = _database.transaction(totalsStore, idbModeReadOnly);
      final totals = txn.objectStore(totalsStore);
      final int bytes;
      if (partition == null) {
        var sum = 0;
        for (final row in await totals.getAll()) {
          sum += (row as Map)['bytes'] as int;
        }
        bytes = sum;
      } else {
        final row = await totals.getObject(partition);
        bytes = row == null ? 0 : (row as Map)['bytes'] as int;
      }
      await txn.completed;
      return bytes;
    }
    // Under a prefix there is no total to read: add up the records that match.
    final names = partition == null ? await _partitions() : [partition];
    final txn = _database.transaction(recordsStore, idbModeReadOnly);
    final records = txn.objectStore(recordsStore);
    var bytes = 0;
    for (final name in names) {
      for (final row in await records.getAll(_prefixRange(name, prefix))) {
        bytes += _asMap(row)['size'] as int;
      }
    }
    await txn.completed;
    return bytes;
  }

  @override
  Future<List<ObjectInfo>> candidates({
    required Set<String> partitions,
    String prefix = '',
    required EvictionOrder order,
    required int limit,
    int skip = 0,
  }) async {
    if (limit <= 0) return const [];
    final wanted = skip + limit;
    final found = <Map<String, Object?>>[];
    final txn = _database.transaction(recordsStore, idbModeReadOnly);
    final records = txn.objectStore(recordsStore);
    for (final partition in partitions) {
      final index = records.index(_indexOf(order));
      final range = _orderRange(order, partition);
      if (prefix.isEmpty) {
        for (final row in await index.getAll(range, wanted)) {
          found.add(_asMap(row));
        }
      } else {
        // No index serves a prefix: walk the order and keep what matches.
        var kept = 0;
        await for (final cursor in index.openCursor(
          range: range,
          autoAdvance: true,
        )) {
          final row = _asMap(cursor.value);
          if ((row['key']! as String).startsWith(prefix)) {
            found.add(row);
            if (++kept >= wanted) break;
          }
        }
      }
    }
    await txn.completed;
    found.sort((a, b) => _compare(order, a, b));
    final from = skip < found.length ? skip : found.length;
    final to = from + limit < found.length ? from + limit : found.length;
    return [for (final row in found.sublist(from, to)) _toInfo(row)];
  }

  @override
  Future<void> noteUse(String partition, String key, DateTime at) async {
    try {
      final id = '$partition\u0000$key';
      final last = _lastNoted[id];
      if (last != null && at.difference(last).abs() < _useWindow) return;
      _lastNoted[id] = at;
      if (_lastNoted.length > 4096) {
        final cutoff = _now().subtract(_useWindow);
        _lastNoted.removeWhere((_, noted) => noted.isBefore(cutoff));
      }
      final txn = _database.transaction(recordsStore, idbModeReadWrite);
      final records = txn.objectStore(recordsStore);
      final raw = await records.getObject([partition, key]);
      if (raw != null) {
        final record = Map<String, Object?>.of(_asMap(raw));
        final used = at.toUtc().microsecondsSinceEpoch;
        final before = record['lastAccessed'] as int?;
        _setUse(
          record,
          before != null && before > used ? before : used,
          (record['accessCount']! as int) + 1,
        );
        await records.put(record);
      }
      await txn.completed;
    } catch (error, stackTrace) {
      _onError?.call(error, stackTrace);
    }
  }

  /// How many files, or records, a rebuild handles in one transaction: small enough
  /// that a lookup or a write made meanwhile waits for one page and not for the rebuild.
  static const int rebuildPageSize = 500;

  /// **Only for a database that was lost or replaced, or whose files were removed from
  /// outside** (the journal keeps a healthy one in step by itself, see
  /// [JournaledMetadataStore]). It works in pages of [rebuildPageSize], each its own
  /// transaction, so the store stays usable while it runs, and it leaves alone whatever
  /// a running writer may be in the middle of: a record committed, or a file written,
  /// since just before the rebuild began, and a key the journal owes an operation for.
  @override
  Future<RebuildReport> rebuild(
    String partition,
    Stream<DataEntry> dataListing,
  ) async {
    // The listing is of the files as they were from about now. Whatever is committed
    // after this moment the listing may not show, so it is left for the next pass:
    // judging it by the clock when the listing ends would delete the record of a write
    // that landed while a long listing ran. The grace period is for a record that is
    // just behind its bytes and for clocks that differ a little.
    final cutoff = _now()
        .subtract(_rebuildGrace)
        .toUtc()
        .microsecondsSinceEpoch;
    var kept = 0;
    var added = 0;
    var dropped = 0;
    var restored = 0;
    final listed = <String>{};
    SnapshotLookup? snapshot;
    var snapshotAsked = false;

    // ── Every file has a record ──
    Future<void> page(List<DataEntry> files) async {
      // The snapshot is a file read, which cannot happen inside a transaction (a
      // browser ends one that waits for anything but its own requests), so whether
      // it is needed is found out first.
      final source = snapshotSource;
      if (source != null && !snapshotAsked) {
        final txn = _database.transaction(recordsStore, idbModeReadOnly);
        final records = txn.objectStore(recordsStore);
        var lost = false;
        for (final file in files) {
          if (await records.getObject([partition, file.key]) == null) {
            lost = true;
            break;
          }
        }
        await txn.completed;
        if (lost) {
          snapshotAsked = true;
          snapshot = await source();
        }
      }
      final txn = _database.transaction([
        recordsStore,
        totalsStore,
        operationsStore,
      ], idbModeReadWrite);
      final records = txn.objectStore(recordsStore);
      final owed = await txn.objectStore(operationsStore).getAll();
      var bytes = 0;
      var count = 0;
      for (final file in files) {
        final raw = await records.getObject([partition, file.key]);
        if (raw == null) {
          // No record: a write that has not committed yet, a delete whose file is
          // still to go, or a file that lost its record.
          if (file.modified.toUtc().microsecondsSinceEpoch > cutoff) continue;
          if (_owes(owed, partition, file.key)) continue;
          // What the bytes do not say comes from the snapshot, for the same object.
          final before = snapshot?.recordOf(partition, file.key);
          final same = before != null && before.size == file.size;
          if (same) restored++;
          await records.put(
            _toRecord(
              partition,
              ObjectInfo(
                key: file.key,
                size: file.size,
                lastModified: file.modified,
                contentType: same ? before.contentType : null,
                metadata: same
                    ? {
                        ...before.metadata,
                        if (before.lastAccessed != null)
                          _accessedAtKey: '${before.lastAccessed}',
                        if (before.accessCount > 0)
                          _accessCountKey: '${before.accessCount}',
                      }
                    : const {},
              ),
            ),
          );
          added++;
          bytes += file.size;
          count++;
          continue;
        }
        final record = Map<String, Object?>.of(_asMap(raw));
        final size = record['size']! as int;
        if (size != file.size &&
            !_recent(record, cutoff) &&
            !_owes(owed, partition, file.key)) {
          // The bytes are the truth about size and time, whatever the record says.
          record['size'] = file.size;
          record['lastModified'] = file.modified.toUtc().microsecondsSinceEpoch;
          _setUse(
            record,
            record['lastAccessed'] as int?,
            record['accessCount']! as int,
          );
          await records.put(record);
          bytes += file.size - size;
        }
        kept++;
      }
      await _addToTotals(txn, partition, bytes: bytes, count: count);
      await txn.completed;
    }

    var buffer = <DataEntry>[];
    await for (final entry in dataListing) {
      listed.add(entry.key);
      buffer.add(entry);
      if (buffer.length >= rebuildPageSize) {
        await page(buffer);
        buffer = <DataEntry>[];
      }
    }
    if (buffer.isNotEmpty) await page(buffer);

    // ── Every record has a file ──
    String? after;
    while (true) {
      final read = _database.transaction(recordsStore, idbModeReadOnly);
      final rows = await read
          .objectStore(recordsStore)
          .getAll(
            KeyRange.bound(
              [partition, after ?? ''],
              [partition, '￿'],
              after != null,
            ),
            rebuildPageSize,
          );
      await read.completed;
      if (rows.isEmpty) break;
      final unlisted = <String>[];
      for (final record in rows.map(_asMap)) {
        final key = record['key']! as String;
        if (listed.contains(key)) continue;
        if (_recent(record, cutoff)) {
          kept++;
        } else {
          unlisted.add(key);
        }
      }
      if (unlisted.isNotEmpty) {
        final txn = _database.transaction([
          recordsStore,
          totalsStore,
          operationsStore,
        ], idbModeReadWrite);
        final records = txn.objectStore(recordsStore);
        final owed = await txn.objectStore(operationsStore).getAll();
        var bytes = 0;
        var count = 0;
        for (final key in unlisted) {
          // Read again: it may have been rewritten, or removed, since the page.
          final raw = await records.getObject([partition, key]);
          if (raw == null) continue;
          final record = _asMap(raw);
          if (_recent(record, cutoff) || _owes(owed, partition, key)) {
            kept++;
            continue;
          }
          await records.delete([partition, key]);
          dropped++;
          bytes -= record['size']! as int;
          count--;
        }
        await _addToTotals(txn, partition, bytes: bytes, count: count);
        await txn.completed;
      }
      if (rows.length < rebuildPageSize) break;
      after = _asMap(rows.last)['key']! as String;
    }
    return RebuildReport(
      kept: kept,
      added: added,
      dropped: dropped,
      restored: restored,
    );
  }

  /// Whether [record] was committed after [cutoff]: by a writer that may still be at
  /// work.
  bool _recent(Map<String, Object?> record, int cutoff) =>
      ((record['committedAt'] ?? record['lastModified'])! as int) > cutoff;

  /// Sets the totals of [partition] to what its records add up to. A total changes in
  /// the transaction of its record, so it is only ever wrong in a damaged database
  /// (what [check] reports). One transaction over the whole partition: writers wait
  /// for it, which is the price of an answer that is exact.
  Future<void> recountTotals(String partition) async {
    final txn = _database.transaction([
      recordsStore,
      totalsStore,
    ], idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    var bytes = 0;
    var count = 0;
    String? after;
    while (true) {
      final rows = await records.getAll(
        KeyRange.bound(
          [partition, after ?? ''],
          [partition, '￿'],
          after != null,
        ),
        rebuildPageSize,
      );
      for (final record in rows.map(_asMap)) {
        bytes += record['size']! as int;
        count++;
      }
      if (rows.length < rebuildPageSize) break;
      after = _asMap(rows.last)['key']! as String;
    }
    await txn.objectStore(totalsStore).put({
      'partition': partition,
      'bytes': bytes,
      'count': count,
    });
    await txn.completed;
  }

  // ── Helpers ────────────────────────────────────────────────────────────────

  /// Every partition that has a totals row.
  Future<List<String>> _partitions() async {
    final txn = _database.transaction(totalsStore, idbModeReadOnly);
    final keys = await txn.objectStore(totalsStore).getAllKeys();
    await txn.completed;
    return [for (final key in keys) key as String];
  }

  /// Adds [bytes] and [count] to the totals row of [partition], inside [txn].
  Future<void> _addToTotals(
    Transaction txn,
    String partition, {
    required int bytes,
    required int count,
  }) async {
    if (bytes == 0 && count == 0) return;
    final totals = txn.objectStore(totalsStore);
    final row = await totals.getObject(partition);
    final current = row == null ? const <String, Object?>{} : _asMap(row);
    await totals.put({
      'partition': partition,
      'bytes': ((current['bytes'] as int?) ?? 0) + bytes,
      'count': ((current['count'] as int?) ?? 0) + count,
    });
  }

  /// The record of [info]: its fields, and the two use fields taken out of its
  /// metadata, where a copy of an object carries them.
  Map<String, Object?> _toRecord(
    String partition,
    ObjectInfo info, {
    String? staged,
  }) {
    final metadata = Map<String, String>.of(info.metadata);
    final accessedAt = int.tryParse(metadata.remove(_accessedAtKey) ?? '');
    final accessCount =
        int.tryParse(metadata.remove(_accessCountKey) ?? '') ?? 0;
    final record = <String, Object?>{
      'partition': partition,
      'key': info.key,
      'size': info.size,
      'lastModified': info.lastModified.toUtc().microsecondsSinceEpoch,
      // When this record was written, which is not when the bytes were: a file moved
      // in keeps the time it had. A rebuild leaves alone what was committed since its
      // listing began.
      'committedAt': _now().toUtc().microsecondsSinceEpoch,
      'metadata': metadata,
    };
    final contentType = info.contentType;
    if (contentType != null) record['contentType'] = contentType;
    // The staged object that holds the bytes until it is promoted to the key.
    if (staged != null) record['staged'] = staged;
    _setUse(record, accessedAt, accessCount);
    return record;
  }

  /// Sets the use fields of [record] and the `lastUsed` they decide.
  void _setUse(Map<String, Object?> record, int? accessedAt, int accessCount) {
    final written = record['lastModified']! as int;
    if (accessedAt == null) {
      record.remove('lastAccessed');
    } else {
      record['lastAccessed'] = accessedAt;
    }
    record['accessCount'] = accessCount;
    record['lastUsed'] = accessedAt != null && accessedAt > written
        ? accessedAt
        : written;
  }

  /// The [ObjectInfo] of a record, with the use fields as the metadata cellar's
  /// policies read.
  ObjectInfo _toInfo(Map<String, Object?> record) {
    final metadata = _metadataOf(record);
    final accessedAt = record['lastAccessed'] as int?;
    final accessCount = record['accessCount']! as int;
    if (accessedAt != null) metadata[_accessedAtKey] = '$accessedAt';
    if (accessCount > 0) metadata[_accessCountKey] = '$accessCount';
    return ObjectInfo(
      key: record['key']! as String,
      size: record['size']! as int,
      lastModified: DateTime.fromMicrosecondsSinceEpoch(
        record['lastModified']! as int,
        isUtc: true,
      ),
      contentType: record['contentType'] as String?,
      metadata: metadata,
    );
  }

  /// The caller's metadata of a record, as a new map.
  Map<String, String> _metadataOf(Map<String, Object?> record) {
    final raw = record['metadata'];
    if (raw is! Map) return <String, String>{};
    return {
      for (final entry in raw.entries)
        entry.key as String: entry.value as String,
    };
  }

  /// A record as a map with string keys, whichever engine produced it.
  Map<String, Object?> _asMap(Object? raw) => {
    for (final entry in (raw! as Map).entries) entry.key as String: entry.value,
  };

  /// The range of the primary key that holds the keys of [partition] that start with
  /// [prefix].
  KeyRange _prefixRange(String partition, String prefix) =>
      KeyRange.bound([partition, prefix], [partition, '$prefix￿']);

  /// The name of the index that serves [order].
  String _indexOf(EvictionOrder order) => switch (order) {
    EvictionOrder.oldestWritten => byModified,
    EvictionOrder.leastRecentlyUsed => byUsed,
    EvictionOrder.leastFrequentlyUsed => byCount,
  };

  /// The range of index keys that holds every record of [partition].
  KeyRange _orderRange(EvictionOrder order, String partition) =>
      switch (order) {
        EvictionOrder.leastFrequentlyUsed => KeyRange.bound(
          [partition, 0, 0],
          [partition, _maxInt, _maxInt],
        ),
        _ => KeyRange.bound([partition, 0], [partition, _maxInt]),
      };

  /// Which of two records of different partitions is evicted first under [order]; a
  /// tie is broken by key.
  int _compare(
    EvictionOrder order,
    Map<String, Object?> a,
    Map<String, Object?> b,
  ) {
    int by(String field) => (a[field]! as int).compareTo(b[field]! as int);
    final primary = switch (order) {
      EvictionOrder.oldestWritten => by('lastModified'),
      EvictionOrder.leastRecentlyUsed => by('lastUsed'),
      EvictionOrder.leastFrequentlyUsed => () {
        final byCount = by('accessCount');
        return byCount != 0 ? byCount : by('lastUsed');
      }(),
    };
    if (primary != 0) return primary;
    final byKey = (a['key']! as String).compareTo(b['key']! as String);
    return byKey != 0
        ? byKey
        : (a['partition']! as String).compareTo(b['partition']! as String);
  }
}
