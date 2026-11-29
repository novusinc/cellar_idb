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
/// is nearly always empty. `rebuilds` holds one row per partition: whether its records
/// have been checked against its files since this database was made, and how far a
/// rebuild that is not finished has got.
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

  /// The object store of where each partition's rebuild stands.
  static const String rebuildsStore = 'rebuilds';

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
      database.createObjectStore(rebuildsStore, keyPath: 'partition');
    }
  }

  final Database _database;
  final DateTime Function() _now;
  final Duration _useWindow;
  final Duration _rebuildGrace;
  final void Function(Object error, StackTrace stackTrace)? _onError;

  /// When each object's last use was written, for the throttle of [noteUse].
  final Map<String, DateTime> _lastNoted = {};

  /// The rebuilds that are running, one a partition.
  final Map<String, Future<RebuildReport>> _rebuilding = {};

  /// The snapshot, read once for the rebuilds and adoptions that are going on.
  Future<SnapshotLookup?>? _snapshot;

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
  Future<Map<String, String>> keysNamingStaged(
    String partition,
    Set<String> staged,
  ) async {
    final named = <String, String>{};
    if (staged.isEmpty) return named;
    // No index serves this, and it is asked only when staged bytes were left with no
    // note, which a kill in the middle of a write does: one walk of the records.
    final records = _RecordPages(this, partition, null, rebuildKeysPerPage);
    for (
      var record = await records.next();
      record != null && named.length < staged.length;
      record = await records.next()
    ) {
      final id = record['staged'];
      if (id is String && staged.contains(id)) {
        named[id] = record['key']! as String;
      }
    }
    return named;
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

  /// How many records a rebuild writes in one transaction. Whoever else wants the
  /// database waits for the transaction in hand, so this is what a lookup made during a
  /// rebuild waits. Measured on SQLite, 50,000 files with no records: at 50 a lookup
  /// waits 11 ms (p95 13) and the rebuild takes 11.8 s; at 500 it waits 103 ms and the
  /// rebuild takes 10.5 s; at 5,000, 864 ms and 8.7 s. A larger page buys little
  /// speed and costs the wait in full.
  static const int rebuildPageSize = 50;

  /// How many keys a rebuild looks at in one page when there is nothing to write for
  /// them: reading is cheap, and a page ends by writing down how far it got.
  static const int rebuildKeysPerPage = 1000;

  @override
  Future<RebuildState> rebuildState(String partition) async {
    final txn = _database.transaction(rebuildsStore, idbModeReadOnly);
    final row = await txn.objectStore(rebuildsStore).getObject(partition);
    await txn.completed;
    return _toRebuildState(row == null ? null : _asMap(row));
  }

  RebuildState _toRebuildState(Map<String, Object?>? row) => RebuildState(
    done: row?['done'] == true,
    cursor: row?['cursor'] as String?,
    soFar: RebuildReport(
      kept: (row?['kept'] as int?) ?? 0,
      added: (row?['added'] as int?) ?? 0,
      dropped: (row?['dropped'] as int?) ?? 0,
      restored: (row?['restored'] as int?) ?? 0,
    ),
  );

  @override
  Future<void> markRebuildNeeded(String partition) async {
    final txn = _database.transaction(rebuildsStore, idbModeReadWrite);
    await txn.objectStore(rebuildsStore).put({
      'partition': partition,
      'done': false,
    });
    await txn.completed;
  }

  /// Says that no partition's records can be trusted to match its files (the database
  /// failed its check): every partition's next rebuild starts from the beginning.
  Future<void> markAllRebuildsNeeded() async {
    final txn = _database.transaction(rebuildsStore, idbModeReadWrite);
    await txn.objectStore(rebuildsStore).clear();
    await txn.completed;
  }

  /// Whether a rebuild has been begun and not finished, in any partition.
  Future<bool> anyRebuildUnfinished() async {
    final txn = _database.transaction(rebuildsStore, idbModeReadOnly);
    final rows = await txn.objectStore(rebuildsStore).getAll();
    await txn.completed;
    return rows.any((row) => _asMap(row)['done'] != true);
  }

  /// Whether any partition has a rebuild on record, finished or not.
  Future<bool> anyRebuildRecorded() async {
    final txn = _database.transaction(rebuildsStore, idbModeReadOnly);
    final count = await txn.objectStore(rebuildsStore).count();
    await txn.completed;
    return count > 0;
  }

  /// The snapshot, read once and kept while a rebuild or an adoption needs it.
  Future<SnapshotLookup?> _snapshotOnce() {
    final source = snapshotSource;
    if (source == null) return Future.value();
    return _snapshot ??= source();
  }

  /// The record of a file that has none: what the bytes say, and from [snapshot] what
  /// they do not, for the same object (the same size).
  Map<String, Object?> _adopted(
    String partition,
    DataEntry file,
    SnapshotLookup? snapshot,
  ) {
    final before = snapshot?.recordOf(partition, file.key);
    final same = before != null && before.size == file.size;
    return _toRecord(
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
    )..['restored'] = same;
  }

  @override
  Future<bool> adopt(String partition, DataEntry file) async {
    // A file read, so before the transaction: a browser ends one that waits for
    // anything but its own requests.
    final snapshot = await _snapshotOnce();
    final txn = _database.transaction([
      recordsStore,
      totalsStore,
      operationsStore,
    ], idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    var adopted = false;
    // Each await is a statement of its own: an await inside the right-hand side of
    // `&&` never completed when this was compiled to WebAssembly (dart2wasm, Dart
    // 3.14) and the left-hand side was false.
    final existing = await records.getObject([partition, file.key]);
    if (existing == null) {
      final owed = await txn.objectStore(operationsStore).getAll();
      if (!_owes(owed, partition, file.key)) {
        await records.put(
          _adopted(partition, file, snapshot)..remove('restored'),
        );
        await _addToTotals(txn, partition, bytes: file.size, count: 1);
        adopted = true;
      }
    }
    await txn.completed;
    return adopted;
  }

  /// **Only for a database that was lost or replaced, or whose files were removed from
  /// outside** (the journal keeps a healthy one in step by itself, see
  /// [JournaledMetadataStore]). It walks the files and the records of [partition]
  /// together, **once, in the order of the keys**, so [dataListing] must be in that
  /// order: a file with no record gets one, a record with no file is removed, and a
  /// record whose size is not its file's takes the file's.
  ///
  /// - **In pages**, each its own transaction: at most [pageSize] records written
  ///   ([rebuildPageSize]), or [rebuildKeysPerPage] keys looked at with nothing to
  ///   write, with [pause] between pages, so the store stays usable meanwhile.
  /// - **It remembers how far it got**, in the transaction of each page. A rebuild
  ///   that is interrupted (the application is closed) takes up after the last key it
  ///   dealt with the next time it is called; one that finished starts again from the
  ///   beginning. [stop], asked between pages, ends this run early.
  /// - **It leaves alone what a running writer may be in the middle of**: a record
  ///   committed since just before this run began, and a key the journal owes an
  ///   operation for.
  ///
  /// The report is of the whole rebuild, every run of it. [onProgress] is told after
  /// each page.
  @override
  Future<RebuildReport> rebuild(
    String partition,
    Stream<DataEntry> dataListing, {
    Duration pause = Duration.zero,
    int pageSize = rebuildPageSize,
    bool Function()? stop,
    void Function(RebuildState state)? onProgress,
  }) async {
    // One at a time for a partition: a second caller gets the run in hand.
    final running = _rebuilding[partition];
    if (running != null) {
      unawaited(dataListing.drain<void>().catchError((Object _) {}));
      return running;
    }
    final run = _rebuild(
      partition,
      dataListing,
      pause: pause,
      pageSize: pageSize,
      stop: stop,
      onProgress: onProgress,
    );
    _rebuilding[partition] = run;
    try {
      return await run;
    } finally {
      _rebuilding.removeWhere((name, _) => name == partition);
      // The snapshot is large: let it go when nobody is rebuilding.
      if (_rebuilding.isEmpty) _snapshot = null;
    }
  }

  Future<RebuildReport> _rebuild(
    String partition,
    Stream<DataEntry> dataListing, {
    required Duration pause,
    required int pageSize,
    required bool Function()? stop,
    required void Function(RebuildState state)? onProgress,
  }) async {
    // The listing is of the files as they were from about now. Whatever is committed
    // after this moment the listing may not show, so it is left for another run. The
    // grace period is for a record that is just behind its bytes and for clocks that
    // differ a little.
    final cutoff = _now()
        .subtract(_rebuildGrace)
        .toUtc()
        .microsecondsSinceEpoch;
    var state = await rebuildState(partition);
    if (state.done) {
      // Asked again of a partition that was in line: a new rebuild, from the start.
      await markRebuildNeeded(partition);
      state = await rebuildState(partition);
    }
    final cursor = state.cursor;
    var kept = state.soFar.kept;
    var added = state.soFar.added;
    var dropped = state.soFar.dropped;
    var restored = state.soFar.restored;

    final files = StreamIterator(dataListing);
    final records = _RecordPages(this, partition, cursor, rebuildKeysPerPage);
    try {
      String? previous;
      Future<DataEntry?> nextFile() async {
        while (await files.moveNext()) {
          final file = files.current;
          if (previous != null && file.key.compareTo(previous!) <= 0) {
            throw ArgumentError(
              'the listing is not in the order of the keys: "${file.key}" '
              'after "$previous"',
            );
          }
          previous = file.key;
          // What an earlier run dealt with.
          if (cursor == null || file.key.compareTo(cursor) > 0) return file;
        }
        return null;
      }

      SnapshotLookup? snapshot;
      var snapshotRead = false;
      final page = <_Step>[];

      /// Does the steps of a page in one transaction, with how far that is.
      Future<void> commitPage(String upTo, {bool done = false}) async {
        if (!snapshotRead && page.any((step) => step.record == null)) {
          snapshotRead = true;
          snapshot = await _snapshotOnce();
        }
        final txn = _database.transaction([
          recordsStore,
          totalsStore,
          operationsStore,
          rebuildsStore,
        ], idbModeReadWrite);
        final store = txn.objectStore(recordsStore);
        final owed = await txn.objectStore(operationsStore).getAll();
        var bytes = 0;
        var count = 0;
        for (final step in page) {
          final file = step.file;
          final key = step.key;
          if (step.record == null) {
            // A file with no record, as it looked a moment ago: look again.
            if (await store.getObject([partition, key]) != null) {
              kept++;
            } else if (!_owes(owed, partition, key)) {
              final record = _adopted(partition, file!, snapshot);
              if (record.remove('restored') == true) restored++;
              await store.put(record);
              added++;
              bytes += file.size;
              count++;
            }
          } else if (file == null) {
            // A record with no file. It may have been rewritten since the page.
            final raw = await store.getObject([partition, key]);
            if (raw == null) continue;
            final record = _asMap(raw);
            if (_recent(record, cutoff) || _owes(owed, partition, key)) {
              kept++;
            } else {
              await store.delete([partition, key]);
              dropped++;
              bytes -= record['size']! as int;
              count--;
            }
          } else {
            if (step.record!['size'] != file.size) {
              final raw = await store.getObject([partition, key]);
              if (raw != null) {
                final record = Map<String, Object?>.of(_asMap(raw));
                final size = record['size']! as int;
                if (size != file.size &&
                    !_recent(record, cutoff) &&
                    !_owes(owed, partition, key)) {
                  // The bytes are the truth about size and time.
                  record['size'] = file.size;
                  record['lastModified'] = file.modified
                      .toUtc()
                      .microsecondsSinceEpoch;
                  _setUse(
                    record,
                    record['lastAccessed'] as int?,
                    record['accessCount']! as int,
                  );
                  await store.put(record);
                  bytes += file.size - size;
                }
              }
            }
            kept++;
          }
        }
        await _addToTotals(txn, partition, bytes: bytes, count: count);
        final row = {
          'partition': partition,
          'done': done,
          if (!done) 'cursor': upTo,
          'kept': kept,
          'added': added,
          'dropped': dropped,
          'restored': restored,
        };
        await txn.objectStore(rebuildsStore).put(row);
        await txn.completed;
        page.clear();
        onProgress?.call(_toRebuildState(row));
      }

      var file = await nextFile();
      var record = await records.next();
      var last = cursor ?? '';
      var writes = 0;
      while (file != null || record != null) {
        final recordKey = record?['key'] as String?;
        final order = file == null
            ? 1
            : recordKey == null
            ? -1
            : file.key.compareTo(recordKey);
        if (order < 0) {
          page.add(_Step(file!.key, file, null));
          last = file.key;
          file = await nextFile();
          writes++;
        } else if (order > 0) {
          page.add(_Step(recordKey!, null, record));
          last = recordKey;
          record = await records.next();
          writes++;
        } else {
          page.add(_Step(recordKey!, file, record));
          if (record!['size'] != file!.size) writes++;
          last = recordKey;
          file = await nextFile();
          record = await records.next();
        }
        if (writes >= pageSize || page.length >= rebuildKeysPerPage) {
          writes = 0;
          await commitPage(last);
          if (stop?.call() ?? false) {
            return RebuildReport(
              kept: kept,
              added: added,
              dropped: dropped,
              restored: restored,
            );
          }
          if (pause > Duration.zero) await Future<void>.delayed(pause);
        }
      }
      await commitPage(last, done: true);
    } finally {
      await files.cancel();
    }
    // A total changes with its record, so one that is wrong is damage; this is the
    // moment to find it, when every record has just been looked at.
    final txn = _database.transaction([
      recordsStore,
      totalsStore,
    ], idbModeReadOnly);
    final counted = await txn
        .objectStore(recordsStore)
        .count(_prefixRange(partition, ''));
    final row = await txn.objectStore(totalsStore).getObject(partition);
    await txn.completed;
    if (counted != (row == null ? 0 : _asMap(row)['count'])) {
      await recountTotals(partition);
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
          [partition, '\uffff'],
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
      KeyRange.bound([partition, prefix], [partition, '$prefix\uffff']);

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

/// One key of a rebuild's page: its file, its record as a page read it, or both.
class _Step {
  _Step(this.key, this.file, this.record);

  final String key;
  final DataEntry? file;
  final Map<String, Object?>? record;
}

/// The records of a partition after a key, in the order of the keys, read a page at
/// a time, each page its own transaction.
class _RecordPages {
  _RecordPages(this._store, this._partition, this._after, this._pageSize);

  final IdbFileMetadataStore _store;
  final String _partition;
  String? _after;
  final int _pageSize;
  List<Map<String, Object?>> _page = const [];
  var _index = 0;
  var _ended = false;

  /// The next record, or null when there are no more.
  Future<Map<String, Object?>?> next() async {
    if (_index >= _page.length) {
      if (_ended) return null;
      final txn = _store._database.transaction(
        IdbFileMetadataStore.recordsStore,
        idbModeReadOnly,
      );
      final rows = await txn
          .objectStore(IdbFileMetadataStore.recordsStore)
          .getAll(
            KeyRange.bound(
              [_partition, _after ?? ''],
              [_partition, '\uffff'],
              _after != null,
            ),
            _pageSize,
          );
      await txn.completed;
      _page = [for (final row in rows) _store._asMap(row)];
      _index = 0;
      _ended = rows.length < _pageSize;
      if (_page.isEmpty) return null;
      _after = _page.last['key']! as String;
    }
    return _page[_index++];
  }
}
