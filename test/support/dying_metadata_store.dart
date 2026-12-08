import 'dart:async';

import 'package:cellar/cellar.dart' show EvictionOrder;
import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';

import 'faulty_data_store.dart' show Killed;

/// A [JournaledMetadataStore] that can die, as the database connection of a process
/// that is killed does: once [dead], every call throws [Killed] and changes nothing.
/// A call already in flight finishes, as a transaction the database had already been
/// handed does. With a [FaultyDataStore] that dies at the same moment, it stands for a
/// kill at any point of any operation.
class DyingMetadataStore implements JournaledMetadataStore {
  /// A store that does what [inner] does until it is told to die.
  DyingMetadataStore(this.inner);

  /// The store that does the work.
  final JournaledMetadataStore inner;

  /// Whether it has died.
  bool dead = false;

  @override
  Future<void> followBackupOf(String partition, DataStore data) =>
      inner.followBackupOf(partition, data);

  /// When set, a commit of staged bytes waits for it before it happens: a commit that
  /// is slow to come (a database another tab keeps busy, a process suspended).
  Completer<void>? holdCommit;

  Future<T> _alive<T>(Future<T> Function() call) async {
    if (dead) throw Killed();
    return call();
  }

  @override
  Future<ObjectInfo?> get(String partition, String key) =>
      _alive(() => inner.get(partition, key));

  @override
  Future<List<ObjectInfo>> list(String partition, String prefix) =>
      _alive(() => inner.list(partition, prefix));

  @override
  Future<List<ObjectInfo>> withMd5(String partition, String md5) =>
      _alive(() => inner.withMd5(partition, md5));

  @override
  Future<void> commit(String partition, ObjectInfo info) =>
      _alive(() => inner.commit(partition, info));

  @override
  Future<void> remove(String partition, String key) =>
      _alive(() => inner.remove(partition, key));

  @override
  Future<void> removePrefix(String partition, String prefix) =>
      _alive(() => inner.removePrefix(partition, prefix));

  @override
  Future<void> patch(
    String partition,
    String key,
    Map<String, String?> changes,
  ) => _alive(() => inner.patch(partition, key, changes));

  @override
  Future<int> totalBytes({String? partition, String prefix = ''}) =>
      _alive(() => inner.totalBytes(partition: partition, prefix: prefix));

  @override
  Future<List<ObjectInfo>> candidates({
    required Set<String> partitions,
    String prefix = '',
    required EvictionOrder order,
    required int limit,
    int skip = 0,
  }) => _alive(
    () => inner.candidates(
      partitions: partitions,
      prefix: prefix,
      order: order,
      limit: limit,
      skip: skip,
    ),
  );

  /// Never throws, as the contract says: a dead process notes no use, and says
  /// nothing.
  @override
  Future<void> noteUse(String partition, String key, DateTime at) async {
    if (dead) return;
    await inner.noteUse(partition, key, at);
  }

  @override
  Future<RepairReport> repair(
    String partition,
    Stream<DataEntry> dataListing, {
    Duration pause = Duration.zero,
    int pageSize = IdbFileMetadataStore.repairPageSize,
    bool Function()? stop,
    void Function(RepairState state)? onProgress,
  }) => repairFrom(
    partition,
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
    int pageSize = IdbFileMetadataStore.repairPageSize,
    bool Function()? stop,
    void Function(RepairState state)? onProgress,
    void Function(String key, int note)? onDamaged,
  }) => _alive(
    () => inner.repairFrom(
      partition,
      listing,
      pause: pause,
      pageSize: pageSize,
      // A kill stops the walk at its next page, as it stops everything else.
      stop: () => dead || (stop?.call() ?? false),
      onProgress: onProgress,
      onDamaged: onDamaged,
    ),
  );

  @override
  Future<bool> startSweep(String partition) =>
      _alive(() => inner.startSweep(partition));

  @override
  String get databaseName => inner.databaseName;

  @override
  Future<int> commitStaged(
    String partition,
    ObjectInfo info, {
    required String staged,
    int? checksum,
  }) => _alive(() async {
    await holdCommit?.future;
    return inner.commitStaged(
      partition,
      info,
      staged: staged,
      checksum: checksum,
    );
  });

  @override
  Future<int> removeLogged(String partition, String key) =>
      _alive(() => inner.removeLogged(partition, key));

  @override
  Future<int> removePrefixLogged(String partition, String prefix) =>
      _alive(() => inner.removePrefixLogged(partition, prefix));

  @override
  Future<JournalEntry?> entry(String partition, String key) =>
      _alive(() => inner.entry(partition, key));

  @override
  Future<bool> removeIfUnchanged(
    String partition,
    String key,
    JournalEntry seen,
  ) => _alive(() => inner.removeIfUnchanged(partition, key, seen));

  @override
  Future<Map<String, String?>> stagedUnder(String partition, String prefix) =>
      _alive(() => inner.stagedUnder(partition, prefix));

  @override
  Future<Map<String, String>> keysNamingStaged(
    String partition,
    Set<String> staged,
  ) => _alive(() => inner.keysNamingStaged(partition, staged));

  @override
  Future<void> replaceMetadata(
    String partition,
    String key, {
    String? contentType,
    Map<String, String> metadata = const {},
  }) => _alive(
    () => inner.replaceMetadata(
      partition,
      key,
      contentType: contentType,
      metadata: metadata,
    ),
  );

  @override
  Future<List<OwedOperation>> owedOperations(
    String partition, {
    DateTime? before,
  }) => _alive(() => inner.owedOperations(partition, before: before));

  @override
  Future<bool> isOwed(String partition, String key) =>
      _alive(() => inner.isOwed(partition, key));

  @override
  Future<void> clearOperations(Iterable<int> ids) =>
      _alive(() => inner.clearOperations(ids));

  @override
  Future<RepairState> repairState(String partition) =>
      _alive(() => inner.repairState(partition));

  @override
  Future<void> markRepairNeeded(String partition) =>
      _alive(() => inner.markRepairNeeded(partition));

  @override
  Future<int> count(String partition) => _alive(() => inner.count(partition));

  @override
  Future<bool> adopt(String partition, DataEntry file) =>
      _alive(() => inner.adopt(partition, file));
}
