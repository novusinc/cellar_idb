import 'dart:typed_data';

import 'package:sqflite_common/sqlite_api.dart';

/// Thrown by [GuardedDatabaseFactory] in place of `idb_sqflite` deleting a database
/// whose internal version is newer than the one it knows.
class DatabaseDowngradeRefused implements Exception {
  /// A refusal to open [path], whose internal version is [foundVersion], at
  /// [knownVersion].
  const DatabaseDowngradeRefused(
    this.path,
    this.foundVersion,
    this.knownVersion,
  );

  /// The database that was left as it was.
  final String path;

  /// The internal version the file holds.
  final int foundVersion;

  /// The internal version the package that was opening it knows.
  final int knownVersion;

  @override
  String toString() =>
      'DatabaseDowngradeRefused($path: the file is at internal version '
      '$foundVersion, this package knows $knownVersion)';
}

/// A sqflite [DatabaseFactory] that never lets a database be deleted because its
/// internal version is newer than the one asked for.
///
/// `idb_sqflite` opens its database with `onDowngrade: onDatabaseDowngradeDelete`, so a
/// file written by a newer release of it is **emptied without an error** by an older
/// one (a rollback, or a second app on the same file). This factory replaces that hook
/// with a refusal that throws [DatabaseDowngradeRefused] and leaves the file alone. It
/// is handed to `getIdbFactorySqflite` in place of the platform's factory.
///
/// Edge case E26 (docs/DESIGN.md, section 12): found in the spike, on a real file;
/// guarded by "is emptied by idb_sqflite without an error, which is why there is a
/// guard" and "is refused by the guarded factory, and every row is still there".
class GuardedDatabaseFactory implements DatabaseFactory {
  /// A factory that opens through [inner].
  const GuardedDatabaseFactory(this.inner);

  /// The factory every call goes to.
  final DatabaseFactory inner;

  @override
  Future<Database> openDatabase(String path, {OpenDatabaseOptions? options}) {
    if (options == null) return inner.openDatabase(path);
    return inner.openDatabase(
      path,
      options: OpenDatabaseOptions(
        version: options.version,
        onConfigure: options.onConfigure,
        onCreate: options.onCreate,
        onUpgrade: options.onUpgrade,
        onDowngrade: (db, oldVersion, newVersion) {
          throw DatabaseDowngradeRefused(path, oldVersion, newVersion);
        },
        onOpen: options.onOpen,
        readOnly: options.readOnly,
        singleInstance: options.singleInstance,
      ),
    );
  }

  @override
  Future<String> getDatabasesPath() => inner.getDatabasesPath();

  @override
  Future<void> setDatabasesPath(String path) => inner.setDatabasesPath(path);

  @override
  Future<void> deleteDatabase(String path) => inner.deleteDatabase(path);

  @override
  Future<bool> databaseExists(String path) => inner.databaseExists(path);

  @override
  Future<void> writeDatabaseBytes(String path, Uint8List bytes) =>
      inner.writeDatabaseBytes(path, bytes);

  @override
  Future<Uint8List> readDatabaseBytes(String path) =>
      inner.readDatabaseBytes(path);
}
