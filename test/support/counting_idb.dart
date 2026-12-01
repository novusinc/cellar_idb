import 'package:idb_shim/idb_shim.dart';

/// An [IdbFactory] that hands out databases which count the transactions begun on them,
/// to say how many commits a burst of operations came to. Everything else is the engine's.
class CountingIdbFactory implements IdbFactory {
  /// Counts the transactions of the databases opened through [inner].
  CountingIdbFactory(this.inner);

  /// The engine's own factory.
  final IdbFactory inner;

  /// The transactions begun, by mode (`readwrite` or `readonly`).
  final Map<String, int> begun = {};

  /// Forgets what was counted.
  void reset() => begun.clear();

  /// The `readwrite` transactions begun since the last [reset].
  int get writes => begun[idbModeReadWrite] ?? 0;

  @override
  Future<Database> open(
    String dbName, {
    int? version,
    OnUpgradeNeededFunction? onUpgradeNeeded,
    OnBlockedFunction? onBlocked,
  }) async => _CountingDatabase(
    this,
    await inner.open(
      dbName,
      version: version,
      onUpgradeNeeded: onUpgradeNeeded,
      onBlocked: onBlocked,
    ),
  );

  @override
  int cmp(Object first, Object second) => inner.cmp(first, second);

  @override
  Future<IdbFactory> deleteDatabase(
    String name, {
    OnBlockedFunction? onBlocked,
  }) => inner.deleteDatabase(name, onBlocked: onBlocked);

  @override
  // ignore: deprecated_member_use
  bool get supportsDatabaseNames => inner.supportsDatabaseNames;

  @override
  // ignore: deprecated_member_use
  Future<List<String>> getDatabaseNames() => inner.getDatabaseNames();

  @override
  String get name => inner.name;

  @override
  Future<String> getDatabaseFullPath(String name) =>
      inner.getDatabaseFullPath(name);

  @override
  bool get persistent => inner.persistent;

  @override
  // The type is the one of the member this overrides.
  get pathContext => inner.pathContext;
}

class _CountingDatabase implements Database {
  _CountingDatabase(this._factory, this._inner);

  final CountingIdbFactory _factory;
  final Database _inner;

  @override
  Transaction transaction(Object storeNameOrStoreNames, String mode) {
    _factory.begun[mode] = (_factory.begun[mode] ?? 0) + 1;
    return _inner.transaction(storeNameOrStoreNames, mode);
  }

  @override
  Transaction transactionList(List<String> storeNames, String mode) {
    _factory.begun[mode] = (_factory.begun[mode] ?? 0) + 1;
    return _inner.transactionList(storeNames, mode);
  }

  @override
  ObjectStore createObjectStore(
    String name, {
    Object? keyPath,
    bool? autoIncrement,
  }) => _inner.createObjectStore(
    name,
    keyPath: keyPath,
    autoIncrement: autoIncrement,
  );

  @override
  Iterable<String> get objectStoreNames => _inner.objectStoreNames;

  @override
  void deleteObjectStore(String name) => _inner.deleteObjectStore(name);

  @override
  void close() => _inner.close();

  @override
  int get version => _inner.version;

  @override
  Stream<VersionChangeEvent> get onVersionChange => _inner.onVersionChange;

  @override
  String get name => _inner.name;

  @override
  IdbFactory get factory => _factory;
}
