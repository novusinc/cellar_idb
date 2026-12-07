import 'dart:async';

import 'package:cellar/cellar.dart' show EvictionOrder;
import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/src/grouped.dart';
import 'package:cellar_idb/src/journal.dart';
import 'package:cellar_idb/src/snapshot_lookup.dart';
import 'package:idb_shim/idb_shim.dart';

/// The key of the metadata the store keeps as fields, when it was last read.
const String _accessedAtKey = 'cellar.accessedAt';

/// The key of the metadata the store keeps as fields, how many times it was read.
const String _accessCountKey = 'cellar.accessCount';

/// The metadata key whose value is the MD5 digest of an object's bytes, in base64 of the raw
/// 16 bytes (as Cloud Storage reports it): the one key of a caller's metadata that a store
/// keeps an index over, so that "which objects have this digest" is a lookup
/// ([IdbFileMetadataStore.withMd5]) and not a scan of every record. The digest is the
/// caller's: the store neither computes nor checks it, and an object written without it is
/// simply not in the index.
const String md5MetadataKey = 'md5';

/// The largest integer a browser keeps exactly: the end of every range below.
const int _maxInt = 9007199254740991;

/// A [FileMetadataStore] in an IndexedDB database, through `idb_shim`: the browser's
/// IndexedDB on the web, SQLite on the VM and on devices (`idb_sqflite`), sembast in
/// memory in tests.
///
/// **Layout.** Three object stores. `records` holds one record per object under the key
/// `[partition, key]`, with five indexes, each led by the partition so that every order
/// is a range over one partition: `byModified` (`lastModified`, oldest written),
/// `byUsed` (`lastUsed`, least recently used), `byCount` (`accessCount` then
/// `lastUsed`, least frequently used), `bySize` (`size`) and `byMd5` (the digest in the
/// metadata's [md5MetadataKey], for the records that have one). `totals` holds one row per
/// partition, `{bytes, count}`, changed in the same transaction as the record, so "how
/// many bytes" is a read of one row and never a count or a sum. `operations` holds the
/// file operations that are owed (see [JournaledMetadataStore]): a row is written in
/// the transaction that changes a record and cleared when the file has caught up, so it
/// is nearly always empty. `repairs` holds one row per partition: whether its records
/// have been checked against its files since this database was made, how far a
/// repair that is not finished has got, and which runner holds it. `changed` holds,
/// while a partition's repair is pending, the keys the cache has changed since it
/// became pending: what the repair must leave alone, because its listing of the files
/// may be from before (see [repair]). It is empty when no repair is pending.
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
  /// shows an image a hundred times writes it once. [onError] is told of a use that
  /// could not be recorded, which never reaches the reader.
  IdbFileMetadataStore(
    this._database, {
    DateTime Function()? now,
    this._useWindow = const Duration(minutes: 1),
    this._onError,
  }) : _now = now ?? DateTime.now;

  /// The version of the database layout. A new index or store is a new version,
  /// created in [createSchema], which the database runs by itself on the first open at
  /// the higher version and which keeps every record. Version 2 added [changedStore]
  /// and named the store of where each partition's repair stands [repairsStore]; at
  /// version 1 it was `rebuilds`, which the upgrade drops, so that each partition is
  /// checked once (a partition with no row is pending). Version 1 was only ever written
  /// by development builds and the test fixtures. Version 3 added [byMd5], which the
  /// database fills from the records it already holds.
  static const int schemaVersion = 3;

  /// The object store of the records.
  static const String recordsStore = 'records';

  /// The object store of the totals, one row per partition.
  static const String totalsStore = 'totals';

  /// The object store of the file operations that are owed.
  static const String operationsStore = 'operations';

  /// The object store of where each partition's repair stands.
  static const String repairsStore = 'repairs';

  /// What [repairsStore] was called at version 1.
  static const String _version1RepairsStore = 'rebuilds';

  /// The object store of the keys the cache changed while their partition's repair
  /// was pending, under `[partition, key]`.
  static const String changedStore = 'changed';

  /// The stores a journaled change writes in its one transaction.
  static const List<String> _journalStores = [
    recordsStore,
    totalsStore,
    operationsStore,
    repairsStore,
    changedStore,
  ];

  /// The index of the order of writing: `[partition, lastModified]`.
  static const String byModified = 'byModified';

  /// The index of the order of use: `[partition, lastUsed]`.
  static const String byUsed = 'byUsed';

  /// The index of the order of frequency: `[partition, accessCount, lastUsed]`.
  static const String byCount = 'byCount';

  /// The index of size: `[partition, size]`.
  static const String bySize = 'bySize';

  /// The index of the digest: `[partition, metadata.md5]`, a key path into the record's
  /// metadata, so a record is in it when (and only when) its metadata has [md5MetadataKey].
  static const String byMd5 = 'byMd5';

  /// Opens [name] on [factory] at [schemaVersion], creating the layout the first time.
  static Future<IdbFileMetadataStore> open(
    IdbFactory factory,
    String name, {
    DateTime Function()? now,
    Duration useWindow = const Duration(minutes: 1),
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
    if (event.oldVersion < 2) {
      // Version 1's name for the repair rows, which only say how far a repair got.
      if (database.objectStoreNames.contains(_version1RepairsStore)) {
        database.deleteObjectStore(_version1RepairsStore);
      }
      database.createObjectStore(repairsStore, keyPath: 'partition');
      database.createObjectStore(changedStore, keyPath: ['partition', 'key']);
    }
    if (event.oldVersion < 3) {
      // A key path into the metadata: the records that have no digest are not in the
      // index, and the database builds it from the records it already holds.
      event.transaction.objectStore(recordsStore).createIndex(byMd5, [
        'partition',
        'metadata.$md5MetadataKey',
      ]);
    }
  }

  final Database _database;
  final DateTime Function() _now;
  final Duration _useWindow;
  final void Function(Object error, StackTrace stackTrace)? _onError;

  /// When each object's last use was written, for the throttle of [noteUse].
  final Map<String, DateTime> _lastNoted = {};

  /// The repairs that are running, one a partition.
  final Map<String, Future<RepairReport>> _repairing = {};

  /// The snapshot, read once for the repairs and adoptions that are going on.
  Future<SnapshotLookup?>? _snapshot;

  /// Where a repair finds the latest snapshot, if there is one: what a record holds
  /// that is not in the bytes (content type, caller metadata, use) is taken from it for
  /// a file whose record was lost. Set by whoever keeps snapshots.
  Future<SnapshotLookup?> Function()? snapshotSource;

  /// What takes this database's files out of the device's backups, by the means of the
  /// store given. Set by whoever opened a database that is files on a device; null in a
  /// browser, where nothing is backed up.
  Future<void> Function(BackupExcludable store)? backupExclusion;

  /// Whether the partitions followed so far are backed up; null before the first.
  bool? _backedUp;

  /// The exclusion, done once and awaited by every excluded partition, failure and all.
  Future<void>? _excluding;

  @override
  Future<void> followBackupOf(DataStore data) async {
    final exclude = backupExclusion;
    if (exclude == null) return;
    final excluded = switch (data) {
      final BackupExcludable store when store.excludedFromBackup => store,
      _ => null,
    };
    final backedUp = excluded == null;
    if ((_backedUp ??= backedUp) != backedUp) {
      throw StateError(
        'One metadata database cannot hold the records of partitions that are '
        'backed up and of partitions that are not. Open a second database, in a '
        'folder of its own, for the ones that differ.',
      );
    }
    if (excluded != null) await (_excluding ??= exclude(excluded));
  }

  /// The database underneath, for a package that shares its connection.
  Database get database => _database;

  @override
  String get databaseName => _database.name;

  /// Closes the database. Using the store afterwards fails.
  Future<void> close() async {
    _database.close();
  }

  /// The number of records in [partition], from its totals row.
  @override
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
  /// Wrong totals are put right by a repair, which is what a caller does with a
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
  Future<ObjectInfo?> get(String partition, String key) async =>
      (await entry(partition, key))?.info;

  @override
  Future<List<ObjectInfo>> withMd5(String partition, String md5) async {
    final txn = _database.transaction(recordsStore, idbModeReadOnly);
    final index = txn.objectStore(recordsStore).index(byMd5);
    final rows = await index.getAll(KeyRange.only([partition, md5]));
    await txn.completed;
    return [for (final row in rows) _toInfo(_asMap(row))];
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
    final txn = _database.transaction(_journalStores, idbModeReadWrite);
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
    // A record written by hand is a change a pending repair must leave alone too
    // (edge case E19, docs/DESIGN.md section 12).
    await _noteChangedIfPending(txn, partition, key: info.key);
    await txn.completed;
  }

  @override
  Future<void> remove(String partition, String key) async {
    final txn = _database.transaction(_journalStores, idbModeReadWrite);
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
      // Edge case E19 (docs/DESIGN.md, section 12; found by a mutation that no test
      // caught, now guarded by "a record dropped because its file was gone is not made
      // again from a listing that still shows the file").
      // A record dropped because its file was gone: a pending repair whose listing
      // still shows the file must not make the record again.
      await _noteChangedIfPending(txn, partition, key: key);
    }
    await txn.completed;
  }

  @override
  Future<void> removePrefix(String partition, String prefix) async {
    final txn = _database.transaction(_journalStores, idbModeReadWrite);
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
      await _noteChangedIfPending(txn, partition, prefix: prefix);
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
    int? checksum,
  }) => _writes.add(
    _JournalWrite(
      partition,
      info.key,
      info,
      staged: staged,
      checksum: checksum,
    ),
  );

  @override
  Future<int> removeLogged(String partition, String key) =>
      _writes.add(_JournalWrite(partition, key, null));

  /// Group commit: the record writes and removals that arrive while one is being
  /// committed wait for it, and then go together in one transaction, so a burst of
  /// writes (a screen of thumbnails arriving) shares the transaction's fixed cost (its
  /// begin and commit, a flush of the disk, the partition's total, the repair row)
  /// instead of paying it each. One that arrives with nothing in hand is committed at
  /// once: a write alone waits for nothing. Measured over SQLite on a Mac, a burst of 50
  /// writes of 1 KB (`tool/bench_write_path.dart`): see `docs/DESIGN.md`, section 9.
  late final Grouped<_JournalWrite, int> _writes = Grouped(
    _commitGroup,
    // One that cannot be committed would take the others in its transaction down with
    // it: each is then committed alone, so only it fails.
    eachAloneOnFailure: true,
  );

  /// Commits [group] in one transaction, in order, and returns each one's note.
  ///
  /// Each write reads the record it replaces inside the transaction, after the writes
  /// before it in the group, so two writes of one key in one group come out as they
  /// would one after the other. The totals of each partition are written once, with
  /// what the whole group changed; the repair row is read once a partition.
  Future<List<int>> _commitGroup(List<_JournalWrite> group) async {
    final txn = _database.transaction(_journalStores, idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    final operations = txn.objectStore(operationsStore);
    final repairs = txn.objectStore(repairsStore);
    final rows = <String, Map<String, Object?>?>{};
    final bytes = <String, int>{};
    final counts = <String, int>{};
    final notes = <int>[];
    for (final write in group) {
      final partition = write.partition;
      final raw = await records.getObject([partition, write.key]);
      final previous = raw == null ? null : _asMap(raw);
      var size = -((previous?['size'] as int?) ?? 0);
      var count = previous == null ? 0 : -1;
      final info = write.info;
      if (info != null) {
        final record = _toRecord(
          partition,
          info,
          staged: write.staged,
          checksum: write.checksum,
        );
        await records.put(record);
        size += info.size;
        count += 1;
      } else if (previous != null) {
        await records.delete([partition, write.key]);
      }
      bytes[partition] = (bytes[partition] ?? 0) + size;
      counts[partition] = (counts[partition] ?? 0) + count;
      // Edge case E17 (docs/DESIGN.md, section 12), for a removal: found twice, by the
      // scenario tests' model (a delete of an object whose record a repair had not
      // brought back yet was undone by the walk) and by a scenario seed (a delete of a
      // key holding a file put there from outside left the file, and a read still
      // returned it). Guarded by "a delete of a key whose record is not back yet
      // deletes its file too" and "a delete of a key with a file put there from
      // outside, and no record, removes the file". With no record the note is written
      // all the same: a file may be at the key with no record (put there from outside,
      // or one whose record a repair has not brought back yet), and after a delete
      // nothing is at the key.
      notes.add(
        await operations.add({
              'partition': partition,
              'key': write.key,
              'at': _now().toUtc().microsecondsSinceEpoch,
            })
            as int,
      );
      final row = rows.containsKey(partition)
          ? rows[partition]
          : rows[partition] = await _repairRow(repairs, partition);
      if (row?['done'] != true) {
        await _noteChanged(txn, partition, row, key: write.key);
      }
    }
    for (final partition in bytes.keys) {
      await _addToTotals(
        txn,
        partition,
        bytes: bytes[partition]!,
        count: counts[partition]!,
      );
    }
    await txn.completed;
    return notes;
  }

  @override
  Future<int> removePrefixLogged(String partition, String prefix) async {
    final txn = _database.transaction(_journalStores, idbModeReadWrite);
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
    // As for one key (edge case E17): files with no record may be under the prefix.
    final id = await _note(txn, partition, prefix: prefix);
    await txn.completed;
    return id;
  }

  /// Writes the note that the file of [key], or the files under [prefix], are owed,
  /// inside [txn] (which is over [_journalStores]); and, while the partition's repair
  /// is pending, that the cache changed them ([_noteChanged]).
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
    await _noteChangedIfPending(txn, partition, key: key, prefix: prefix);
    return id as int;
  }

  /// [_noteChanged], inside [txn] (over [_journalStores]), if the repair of
  /// [partition] is pending.
  Future<void> _noteChangedIfPending(
    Transaction txn,
    String partition, {
    String? key,
    String? prefix,
  }) async {
    final row = await _repairRow(txn.objectStore(repairsStore), partition);
    if (row?['done'] != true) {
      await _noteChanged(txn, partition, row, key: key, prefix: prefix);
    }
  }

  /// The repair row of [partition] in [repairs], or null when it has none.
  Future<Map<String, Object?>?> _repairRow(
    ObjectStore repairs,
    String partition,
  ) async {
    final raw = await repairs.getObject(partition);
    return raw == null ? null : _asMap(raw);
  }

  /// Notes, inside [txn], that the cache changed [key] of [partition], or everything
  /// under [prefix], while the partition's repair is pending ([row] is its row, or
  /// null for none). The repair leaves such a key alone: its listing of the files may
  /// be from before the change, and the journal keeps the key's file and record in sync
  /// by itself. A key is noted once, however often it changes; a prefix (a sign-out, a
  /// cleared folder: rare) goes in the partition's row.
  ///
  /// Edge case E12 (docs/DESIGN.md, section 12). Without the notes, the walk misjudged
  /// what the cache changed after its listing: a delete ahead of the walk (an eviction
  /// does this) came back as a record with no file, and a record whose bytes landed
  /// after the listing was dropped unless it fell inside a one-minute grace on the
  /// clock. Found by reading the walk against the owner's questions about races;
  /// guarded by the tests of "what the cache changes while a repair walks".
  Future<void> _noteChanged(
    Transaction txn,
    String partition,
    Map<String, Object?>? row, {
    String? key,
    String? prefix,
  }) async {
    if (key != null) {
      await txn.objectStore(changedStore).put({
        'partition': partition,
        'key': key,
      });
      return;
    }
    final prefixes = _changedPrefixes(row);
    if (prefixes.contains(prefix)) return;
    // A partition with no row is pending from the start, and one is made to hold this.
    await txn.objectStore(repairsStore).put({
      ...?row,
      'partition': partition,
      'done': false,
      'changedPrefixes': [...prefixes, prefix!],
    });
  }

  /// The prefixes the cache changed while the repair of [row] was pending.
  List<String> _changedPrefixes(Map<String, Object?>? row) => [
    for (final prefix
        in (row?['changedPrefixes'] as List?) ?? const <Object?>[])
      prefix! as String,
  ];

  /// The record of [key], read with the other reads of one record that arrive while
  /// one is being read: one transaction for all of them ([_GroupedReads]).
  @override
  Future<JournalEntry?> entry(String partition, String key) =>
      _reads.add((partition, key));

  late final Grouped<(String, String), JournalEntry?> _reads = Grouped((
    reads,
  ) async {
    final txn = _database.transaction(recordsStore, idbModeReadOnly);
    final records = txn.objectStore(recordsStore);
    final found = <JournalEntry?>[];
    for (final (partition, key) in reads) {
      final raw = await records.getObject([partition, key]);
      found.add(raw == null ? null : _toEntry(_asMap(raw)));
    }
    await txn.completed;
    return found;
  }, eachAloneOnFailure: false);

  JournalEntry _toEntry(Map<String, Object?> record) => JournalEntry(
    _toInfo(record),
    record['staged'] as String?,
    checksum: record['checksum'] as int?,
  );

  @override
  Future<bool> removeIfUnchanged(
    String partition,
    String key,
    JournalEntry seen,
  ) async {
    final txn = _database.transaction(_journalStores, idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    final raw = await records.getObject([partition, key]);
    var removed = false;
    if (raw != null) {
      final record = _asMap(raw);
      final same =
          record['staged'] == seen.staged &&
          record['size'] == seen.info.size &&
          record['lastModified'] ==
              seen.info.lastModified.toUtc().microsecondsSinceEpoch;
      if (same) {
        await records.delete([partition, key]);
        await _addToTotals(
          txn,
          partition,
          bytes: -(record['size']! as int),
          count: -1,
        );
        // As for any record changed by hand (edge case E19).
        await _noteChangedIfPending(txn, partition, key: key);
        removed = true;
      }
    }
    await txn.completed;
    return removed;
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
    final records = _RecordPages(this, partition, null, repairKeysPerPage);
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

  /// Notes that [key] was used at [at]: its last use moves forward and its count goes up, at
  /// most once a use window for a key. The notes that arrive while one is being committed
  /// go together in one transaction ([_uses]), so a screen of images read for the first
  /// time costs one commit, not one for each, and a read made meanwhile does not wait for
  /// a queue of them. A use that cannot be written is reported and never thrown: a use is
  /// best effort.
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
      await _uses.add((partition, key, at));
    } catch (error, stackTrace) {
      _onError?.call(error, stackTrace);
    }
  }

  /// Group commit for the notes of use, as for the writes ([_writes]): a note alone is
  /// committed at once, and the ones that arrive meanwhile share the next transaction.
  /// One that cannot be committed does not take the others down: each is then committed
  /// alone, so only it is reported.
  late final Grouped<(String, String, DateTime), void> _uses = Grouped(
    _commitUses,
    eachAloneOnFailure: true,
  );

  /// Records [group]'s uses in one transaction, in order: a key noted twice in one group
  /// (a use window of nothing) is counted twice, each after the one before. A key with no
  /// record is skipped.
  Future<List<void>> _commitUses(List<(String, String, DateTime)> group) async {
    final txn = _database.transaction(recordsStore, idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    for (final (partition, key, at) in group) {
      final raw = await records.getObject([partition, key]);
      if (raw == null) continue;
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
    return List<void>.filled(group.length, null);
  }

  /// How many records a repair writes in one transaction. Whoever else wants the
  /// database waits for the transaction in hand, so this is what a lookup made during a
  /// repair waits. Measured on SQLite, 50,000 files with no records: at 50 a lookup
  /// waits 11 ms (p95 13) and the repair takes 11.8 s; at 500 it waits 103 ms and the
  /// repair takes 10.5 s; at 5,000, 864 ms and 8.7 s. A larger page buys little
  /// speed and costs the wait in full.
  static const int repairPageSize = 50;

  /// How many keys a repair looks at in one page when there is nothing to write for
  /// them: reading is cheap, and a page ends by writing down how far it got.
  static const int repairKeysPerPage = 1000;

  @override
  Future<RepairState> repairState(String partition) async {
    final txn = _database.transaction(repairsStore, idbModeReadOnly);
    final row = await txn.objectStore(repairsStore).getObject(partition);
    await txn.completed;
    return _toRepairState(row == null ? null : _asMap(row));
  }

  RepairState _toRepairState(Map<String, Object?>? row) => RepairState(
    done: row?['done'] == true,
    cursor: row?['cursor'] as String?,
    sweep: row?['sweep'] == true,
    doneAt: row?['doneAt'] is int
        ? DateTime.fromMicrosecondsSinceEpoch(
            row!['doneAt']! as int,
            isUtc: true,
          )
        : null,
    soFar: RepairReport(
      kept: (row?['kept'] as int?) ?? 0,
      added: (row?['added'] as int?) ?? 0,
      dropped: (row?['dropped'] as int?) ?? 0,
      restored: (row?['restored'] as int?) ?? 0,
    ),
  );

  /// Says that the records of [partition] may no longer match its files, so that its
  /// next repair starts from the beginning; a repair that is running stops at its next
  /// page, and is begun again by whoever runs it.
  ///
  /// **Call it before the listing for the repair is taken.** From this transaction on,
  /// every change the cache makes in the partition is noted, and the repair leaves those
  /// keys alone; so whatever the listing does not show was either settled before it was
  /// taken or is noted. The notes still owed now are noted too, since their files may
  /// change after the listing.
  @override
  Future<void> markRepairNeeded(String partition) async {
    final txn = _database.transaction([
      repairsStore,
      changedStore,
      operationsStore,
    ], idbModeReadWrite);
    final owed = await txn.objectStore(operationsStore).getAll();
    await _markNeeded(txn, partition, owed);
    await txn.completed;
  }

  /// Begins a routine sweep of [partition]: the same walk as a repair after a loss, a
  /// few pages at a time while the application is used, which finds what changed from
  /// outside (files removed or added) however large the partition is. Nothing when a
  /// repair or a sweep is already pending. Returns whether one was begun.
  @override
  Future<bool> startSweep(String partition) async {
    final txn = _database.transaction([
      repairsStore,
      changedStore,
      operationsStore,
    ], idbModeReadWrite);
    final raw = await txn.objectStore(repairsStore).getObject(partition);
    final begun = raw != null && _asMap(raw)['done'] == true;
    if (begun) {
      final owed = await txn.objectStore(operationsStore).getAll();
      await _markNeeded(txn, partition, owed, sweep: true);
    }
    await txn.completed;
    return begun;
  }

  /// Says that no partition's records can be trusted to match its files (the database
  /// failed its check): every partition's next repair starts from the beginning.
  Future<void> markAllRepairsNeeded() async {
    final txn = _database.transaction([
      repairsStore,
      changedStore,
      operationsStore,
      totalsStore,
    ], idbModeReadWrite);
    final owed = await txn.objectStore(operationsStore).getAll();
    final partitions = {
      for (final key in await txn.objectStore(totalsStore).getAllKeys())
        key as String,
      for (final key in await txn.objectStore(repairsStore).getAllKeys())
        key as String,
      for (final note in owed) _asMap(note)['partition']! as String,
    };
    for (final partition in partitions) {
      await _markNeeded(txn, partition, owed);
    }
    await txn.completed;
  }

  /// Marks the repair of [partition] needed inside [txn]: a new generation, from the
  /// beginning, with nothing noted as changed but the keys of the notes still [owed].
  ///
  /// Edge case E13 (docs/DESIGN.md, section 12): a write committed before the mark whose
  /// bytes land after the listing has its note cleared before the walk gets there, and
  /// nothing else would say its record is good. Guarded by "a write whose file lands
  /// after the listing keeps its record, whatever the clock says". The generation is
  /// edge case E14: a run that began before this mark stops at its next page.
  Future<void> _markNeeded(
    Transaction txn,
    String partition,
    List<Object?> owed, {
    bool sweep = false,
  }) async {
    final repairs = txn.objectStore(repairsStore);
    final changed = txn.objectStore(changedStore);
    final raw = await repairs.getObject(partition);
    final generation = raw == null
        ? 0
        : ((_asMap(raw)['generation'] as int?) ?? 0);
    await changed.delete(_prefixRange(partition, ''));
    final prefixes = <String>[];
    for (final note in owed.map(_asMap)) {
      if (note['partition'] != partition) continue;
      final key = note['key'] as String?;
      if (key != null) {
        await changed.put({'partition': partition, 'key': key});
      } else {
        prefixes.add(note['prefix']! as String);
      }
    }
    await repairs.put({
      'partition': partition,
      'done': false,
      'generation': generation + 1,
      if (sweep) 'sweep': true,
      if (prefixes.isNotEmpty) 'changedPrefixes': prefixes,
    });
  }

  /// Whether a key of [partition] was changed by the cache while its repair was
  /// pending, or has a file operation owed: what a repair, and an adoption, must leave
  /// alone. [changedKeys] are the keys noted as changed, [prefixes] the prefixes, and
  /// [owed] the notes.
  bool _leftAlone(
    String partition,
    String key, {
    required Set<String> changedKeys,
    required List<String> prefixes,
    required List<Object?> owed,
  }) =>
      changedKeys.contains(key) ||
      prefixes.any(key.startsWith) ||
      _owes(owed, partition, key);

  /// Whether a repair after a loss (not a routine sweep) has been begun and not
  /// finished, in any partition: while one is, the records are not all back.
  Future<bool> anyRecoveryUnfinished() async {
    final txn = _database.transaction(repairsStore, idbModeReadOnly);
    final rows = await txn.objectStore(repairsStore).getAll();
    await txn.completed;
    return rows
        .map(_asMap)
        .any((row) => row['done'] != true && row['sweep'] != true);
  }

  /// Whether any partition has a repair on record, finished or not.
  Future<bool> anyRepairRecorded() async {
    final txn = _database.transaction(repairsStore, idbModeReadOnly);
    final count = await txn.objectStore(repairsStore).count();
    await txn.completed;
    return count > 0;
  }

  /// The snapshot, read once and kept while a repair or an adoption needs it.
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
    // The checksum only for the same write: the same size and the same time. Edge case
    // E37 (docs/DESIGN.md, section 12): taken for a file of the same size, it was the
    // checksum of an earlier write that happened to be as long, so a good object was
    // judged damaged at its next read and deleted. The content type and the caller's
    // metadata are still taken by size: wrong, they mislead; they delete nothing.
    // Found by a scenario seed after a lost database; guarded by "a record a repair
    // makes takes its checksum from the snapshot, for the same write only".
    final sameWrite =
        same &&
        before.lastModified == file.modified.toUtc().microsecondsSinceEpoch;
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
      // The same object, so the same bytes: a whole read can check them again.
      checksum: sameWrite ? before.checksum : null,
    )..['restored'] = same;
  }

  @override
  Future<bool> adopt(String partition, DataEntry file) async {
    // A file read, so before the transaction: a browser ends one that waits for
    // anything but its own requests. Edge case E21 (docs/DESIGN.md, section 12): found
    // by the browser tests.
    final snapshot = await _snapshotOnce();
    final txn = _database.transaction(_journalStores, idbModeReadWrite);
    final records = txn.objectStore(recordsStore);
    var adopted = false;
    // Each await is a statement of its own: an await inside the right-hand side of
    // `&&` never completed when this was compiled to WebAssembly (dart2wasm, Dart
    // 3.14) and the left-hand side was false. Edge case E10 (docs/DESIGN.md, section
    // 12): found by running the browser tests as WebAssembly, where a lookup hung.
    final raw = await txn.objectStore(repairsStore).getObject(partition);
    final row = raw == null ? null : _asMap(raw);
    // Once the repair is done nothing is noted as changed, so nothing would tell an
    // orphan from a file the cache just deleted: the repair has dealt with it anyway.
    // And a key the cache changed is left alone, as the walk leaves it (edge case E20,
    // guarded by "adopt leaves a key the cache changed while the repair was pending"
    // and "adopt does nothing once the repair is done").
    if (row?['done'] != true) {
      final existing = await records.getObject([partition, file.key]);
      final noted = await txn.objectStore(changedStore).getObject([
        partition,
        file.key,
      ]);
      final owed = await txn.objectStore(operationsStore).getAll();
      final leftAlone = _leftAlone(
        partition,
        file.key,
        changedKeys: {if (noted != null) file.key},
        prefixes: _changedPrefixes(row),
        owed: owed,
      );
      if (existing == null && !leftAlone) {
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
  /// outside** (the journal keeps a healthy one in sync by itself, see
  /// [JournaledMetadataStore]). It walks the files and the records of [partition]
  /// together, **once, in the order of the keys**, so [dataListing] must be in that
  /// order. It changes only what differs: a file with no record gets one, a record with
  /// no file is removed, and a record whose size is not its file's takes the file's. A
  /// partition that is in sync costs a read of its records and nothing written.
  ///
  /// - **Only a partition whose repair is pending is walked**: one whose database is
  ///   new (no row), or that [markRepairNeeded] marked. One that is in sync is left as
  ///   it is, and the report of its last repair returned.
  /// - **The listing must be from after the partition was marked**, never before (see
  ///   [markRepairNeeded]). [repairFrom] asks for it once it has read where the repair
  ///   stands, and a mark after that stops the run at its next page, so it is always
  ///   right. A listing taken beforehand and handed to [repair] is right only if nothing
  ///   can mark the partition in between.
  /// - **It leaves alone every key the cache changed while the repair was pending,**
  ///   and every key with a file operation owed. The journal keeps such a key's file and
  ///   record in sync, and the listing may be from before the change. So no decision
  ///   depends on a clock or on how long a write takes: a key the repair changes is
  ///   one nothing but the outside world has touched since the listing could have
  ///   missed it.
  /// - **In pages**, each its own transaction: at most [pageSize] records written
  ///   ([repairPageSize]), or [repairKeysPerPage] keys looked at with nothing to
  ///   write, with [pause] between pages, so the store stays usable meanwhile.
  /// - **It remembers how far it got**, in the transaction of each page. A repair
  ///   that is interrupted (the application is closed) takes up after the last key it
  ///   dealt with the next time it is called. [stop], asked between pages, ends this run
  ///   early.
  /// - **Each page checks that the repair is still its own**: a run whose repair was
  ///   marked needed again (a new generation) or was finished by another runner stops
  ///   at its next page without writing. That is what makes the result right whoever
  ///   runs it, and however many at once. In one store a second caller gets the run in
  ///   hand; across tabs and processes, the backend's [RepairLock] keeps to one runner,
  ///   so that the work is not done twice.
  ///
  /// The report is of the whole repair, every run of it. [onProgress] is told after
  /// each page.
  @override
  Future<RepairReport> repair(
    String partition,
    Stream<DataEntry> dataListing, {
    Duration pause = Duration.zero,
    int pageSize = repairPageSize,
    bool Function()? stop,
    void Function(RepairState state)? onProgress,
  }) => repairFrom(
    partition,
    // A listing of every file: the walk skips what an earlier run dealt with.
    (_) => dataListing,
    pause: pause,
    pageSize: pageSize,
    stop: stop,
    onProgress: onProgress,
  );

  @override
  Future<RepairReport> repairFrom(
    String partition,
    Stream<DataEntry> Function(String? after) listing, {
    Duration pause = Duration.zero,
    int pageSize = repairPageSize,
    bool Function()? stop,
    void Function(RepairState state)? onProgress,
    void Function(String key, int note)? onDamaged,
  }) async {
    // One at a time for a partition: a second caller gets the run in hand, and its
    // listing is never asked for.
    final running = _repairing[partition];
    if (running != null) return running;
    final run = _repair(
      partition,
      listing,
      pause: pause,
      pageSize: pageSize,
      stop: stop,
      onProgress: onProgress,
      onDamaged: onDamaged,
    );
    _repairing[partition] = run;
    try {
      return await run;
    } finally {
      _repairing.removeWhere((name, _) => name == partition);
      // The snapshot is large: let it go when nobody is repairing.
      if (_repairing.isEmpty) _snapshot = null;
    }
  }

  Future<RepairReport> _repair(
    String partition,
    Stream<DataEntry> Function(String? after) listing, {
    required Duration pause,
    required int pageSize,
    required bool Function()? stop,
    required void Function(RepairState state)? onProgress,
    void Function(String key, int note)? onDamaged,
  }) async {
    // Where the repair stands, read before the listing is asked for: the listing is
    // from after this generation began (edge case E14), and each page checks the
    // generation is still this one.
    final read = _database.transaction(repairsStore, idbModeReadOnly);
    final raw = await read.objectStore(repairsStore).getObject(partition);
    await read.completed;
    final start = raw == null
        ? <String, Object?>{'partition': partition, 'done': false}
        : _asMap(raw);
    final state = _toRepairState(start);
    // In sync: the listing is never asked for.
    if (state.done) return state.soFar;
    final generation = (start['generation'] as int?) ?? 0;
    // Edge case E11 (docs/DESIGN.md, section 12): where the repair got to is in the
    // database, written with each page, and a run takes up after it. Without it, a
    // repair cut short by a close was forgotten: the next open saw a database that was
    // no longer new and left the rest of the files without records. Found when the
    // owner asked what an interruption does; guarded by "a kill during a repair leaves
    // what it had done, and the next run goes on from there".
    final cursor = state.cursor;
    var kept = state.soFar.kept;
    var added = state.soFar.added;
    var dropped = state.soFar.dropped;
    var restored = state.soFar.restored;
    RepairReport report() => RepairReport(
      kept: kept,
      added: added,
      dropped: dropped,
      restored: restored,
    );

    // From after the cursor: what an earlier run dealt with is not listed again.
    final files = StreamIterator(listing(cursor));
    final records = _RecordPages(this, partition, cursor, repairKeysPerPage);
    try {
      String? previous;
      Future<DataEntry?> nextFile() async {
        while (await files.moveNext()) {
          final file = files.current;
          // Refused, not mishandled: the walk and the cursor depend on the order
          // (edge case E23).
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

      final damaged = <(String, int)>[];

      /// Does the steps of a page in one transaction, with how far that is. Returns
      /// false, having changed nothing, when this runner no longer holds the repair.
      Future<bool> commitPage(String upTo, {bool done = false}) async {
        // The page's damaged keys, told once its transaction has committed.
        damaged.clear();
        // The snapshot is read before the transaction opens: a browser ends one that
        // waits for anything but its own requests (edge case E21).
        if (!snapshotRead && page.any((step) => step.record == null)) {
          snapshotRead = true;
          snapshot = await _snapshotOnce();
        }
        final txn = _database.transaction(_journalStores, idbModeReadWrite);
        final repairs = txn.objectStore(repairsStore);
        final rowRaw = await repairs.getObject(partition);
        final row = rowRaw == null ? null : _asMap(rowRaw);
        if (row?['done'] == true ||
            ((row?['generation'] as int?) ?? 0) != generation) {
          // Marked needed again since this run began, or finished by another runner:
          // this run's listing and cursor are no longer the repair's (edge case E14).
          await txn.completed;
          return false;
        }
        final store = txn.objectStore(recordsStore);
        final changed = txn.objectStore(changedStore);
        final owed = await txn.objectStore(operationsStore).getAll();
        final prefixes = _changedPrefixes(row);
        final changedKeys = page.isEmpty
            ? const <String>{}
            : {
                for (final noted in await changed.getAll(
                  KeyRange.bound(
                    [partition, page.first.key],
                    [partition, page.last.key],
                  ),
                ))
                  _asMap(noted)['key']! as String,
              };
        bool leftAlone(String key) => _leftAlone(
          partition,
          key,
          changedKeys: changedKeys,
          prefixes: prefixes,
          owed: owed,
        );
        var bytes = 0;
        var count = 0;
        for (final step in page) {
          final file = step.file;
          final key = step.key;
          // The core of edge case E12 (docs/DESIGN.md, section 12).
          if (leftAlone(key)) {
            // The journal keeps it in sync, and the listing may be older than it.
            if (step.record != null) kept++;
            continue;
          }
          // Nothing but the outside world has changed the key since the listing, so what
          // the listing says of its file is still true. A file and a record that agree
          // need nothing, and no read: the common case of a partition in sync. (Not an
          // edge case but a cost: reading each again made a pass over 50,000 records
          // 1.66 s where it is 0.22 s, measured by tool/bench_repair_cost.dart.)
          if (file != null && step.record?['size'] == file.size) {
            kept++;
            continue;
          }
          // Otherwise the record is read afresh (a lookup may have made it meanwhile).
          final raw = await store.getObject([partition, key]);
          if (file == null) {
            // A record with no file: the file was removed from outside.
            if (raw == null) continue;
            final record = _asMap(raw);
            await store.delete([partition, key]);
            dropped++;
            bytes -= record['size']! as int;
            count--;
          } else if (raw == null) {
            // A file with no record: its record was lost.
            final record = _adopted(partition, file, snapshot);
            if (record.remove('restored') == true) restored++;
            await store.put(record);
            added++;
            bytes += file.size;
            count++;
          } else {
            final record = Map<String, Object?>.of(_asMap(raw));
            final size = record['size']! as int;
            if (size != file.size && record['checksum'] != null) {
              // Bytes of another size than the ones summed: damaged (torn, or changed
              // from outside), as a whole read would find them. The record goes, with a
              // note that the key's file is owed, which the caller settles (the file is
              // deleted) and an open settles after a crash.
              //
              // Edge case E38 (docs/DESIGN.md, section 12): taking the file's size, as
              // for a record with no checksum, dropped the checksum with it, and the
              // torn bytes were read back as the object. Found when the sweep came to
              // run at every open; guarded by "a sweep takes a file of another size than
              // its summed bytes for damage: the object goes".
              await store.delete([partition, key]);
              dropped++;
              bytes -= size;
              count--;
              damaged.add((key, await _note(txn, partition, key: key)));
              continue;
            }
            if (size != file.size) {
              // The bytes are the truth about size and time (nothing summed them).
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
            kept++;
          }
        }
        await _addToTotals(txn, partition, bytes: bytes, count: count);
        final next = {
          'partition': partition,
          'done': done,
          'generation': generation,
          if (row?['sweep'] == true) 'sweep': true,
          if (done) 'doneAt': _now().toUtc().microsecondsSinceEpoch,
          if (!done) ...{
            'cursor': upTo,
            if (prefixes.isNotEmpty) 'changedPrefixes': prefixes,
          },
          'kept': kept,
          'added': added,
          'dropped': dropped,
          'restored': restored,
        };
        await repairs.put(next);
        // Done: nothing is pending, so nothing more is noted, and what was is let go.
        if (done) await changed.delete(_prefixRange(partition, ''));
        await txn.completed;
        page.clear();
        for (final (key, note) in damaged) {
          onDamaged?.call(key, note);
        }
        damaged.clear();
        onProgress?.call(_toRepairState(next));
        return true;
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
        if (writes >= pageSize || page.length >= repairKeysPerPage) {
          writes = 0;
          if (!await commitPage(last)) return report();
          if (stop?.call() ?? false) return report();
          if (pause > Duration.zero) await Future<void>.delayed(pause);
        }
      }
      if (!await commitPage(last, done: true)) return report();
    } finally {
      await files.cancel();
    }
    // A total changes with its record, so one that is wrong is damage; this is the
    // moment to find it, when every record has just been looked at (edge case E24;
    // guarded by "a total that is wrong is put right when the repair ends").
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
    return report();
  }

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
        repairPageSize,
      );
      for (final record in rows.map(_asMap)) {
        bytes += record['size']! as int;
        count++;
      }
      if (rows.length < repairPageSize) break;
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
    int? checksum,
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
      'metadata': metadata,
    };
    final contentType = info.contentType;
    if (contentType != null) record['contentType'] = contentType;
    // The staged object that holds the bytes until it is promoted to the key.
    if (staged != null) record['staged'] = staged;
    // The CRC-32 of the bytes, when they passed through to be summed (`Checksum`).
    if (checksum != null) record['checksum'] = checksum;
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

/// One key of a repair's page: its file, its record as a page read it, or both.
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

/// A record to write, or a removal, waiting for its group's transaction
/// (`IdbFileMetadataStore._commitGroup`).
class _JournalWrite {
  _JournalWrite(
    this.partition,
    this.key,
    this.info, {
    this.staged,
    this.checksum,
  });

  final String partition;
  final String key;

  /// The record to write, or null to remove the key's.
  final ObjectInfo? info;

  /// The staged object the record names, for a write.
  final String? staged;

  /// The CRC-32 of the bytes, for a write whose bytes were summed.
  final int? checksum;
}
