import 'dart:io';

import 'package:sqflite_common/sqlite_api.dart';

/// What `idb_sqflite` keeps in a database file to know it is its own, and which of its
/// releases wrote it.
const String _versionTable = '__version';
const String _versionField = 'value';
const String _signatureField = 'signature';

/// The signature `idb_sqflite` writes.
const String idbSqfliteSignature = 'com.tekartik.idb';

/// The internal version `idb_sqflite` 1.5.3 (and our fork of it) opens a database at.
/// A file at a higher one was written by a newer release of the package.
const int knownIdbSqfliteInternalVersion = 1;

/// What a database file is, before `idb_sqflite` is allowed to touch it.
enum SqliteFileState {
  /// There is no file.
  missing,

  /// A database `idb_sqflite` wrote, at an internal version it knows.
  ok,

  /// A database whose internal version is newer than `idb_sqflite` knows: opening it
  /// would delete it.
  newerThanKnown,

  /// A SQLite database whose bookkeeping row is not one `idb_sqflite` wrote, or is
  /// not there: opening it would drop and recreate its bookkeeping tables and lose
  /// the rows.
  badBookkeeping,

  /// A file that is not a database.
  notADatabase,
}

/// What [inspectSqliteFile] found.
class SqliteFileInspection {
  /// A finding of [state], with the internal version when it could be read.
  const SqliteFileInspection(this.state, {this.internalVersion, this.detail});

  /// What the file is.
  final SqliteFileState state;

  /// The file's internal version (`PRAGMA user_version`), when it could be read.
  final int? internalVersion;

  /// Why it is not [SqliteFileState.ok].
  final String? detail;

  @override
  String toString() =>
      'SqliteFileInspection($state, version: $internalVersion, $detail)';
}

/// Reads the bookkeeping of the database at [path] **read only and without
/// `idb_sqflite`**, to find out whether handing it over is safe.
///
/// Tested on `idb_sqflite` 1.5.3: a file at a newer internal version is deleted by
/// its open without an error, and one whose `__version` row has another signature, or
/// is not exactly one row, has its bookkeeping tables dropped and made again, which
/// loses every record's store. Neither is acceptable for the only copy of the metadata.
///
/// Edge case E27 (docs/DESIGN.md, section 12): found in the spike, on a real file;
/// guarded by "loses its rows when idb_sqflite opens it, which is why it is looked at
/// first" and the tests of `inspectSqliteFile`.
Future<SqliteFileInspection> inspectSqliteFile(
  DatabaseFactory factory,
  String path,
) async {
  if (!File(path).existsSync()) {
    return const SqliteFileInspection(SqliteFileState.missing);
  }
  // Edge case E25 (docs/DESIGN.md, section 12): see [_rollBack].
  if (File('$path-journal').existsSync()) await _rollBack(factory, path);
  Database? database;
  try {
    database = await factory.openDatabase(
      path,
      options: OpenDatabaseOptions(readOnly: true, singleInstance: false),
    );
    final version =
        (await database.rawQuery('PRAGMA user_version')).first.values.first
            as int;
    if (version > knownIdbSqfliteInternalVersion) {
      return SqliteFileInspection(
        SqliteFileState.newerThanKnown,
        internalVersion: version,
        detail:
            'internal version $version, known $knownIdbSqfliteInternalVersion',
      );
    }
    final List<Map<String, Object?>> rows;
    try {
      rows = await database.query(
        _versionTable,
        columns: [_versionField, _signatureField],
      );
    } catch (error) {
      return SqliteFileInspection(
        SqliteFileState.badBookkeeping,
        internalVersion: version,
        detail: 'no $_versionTable table: $error',
      );
    }
    if (rows.length != 1) {
      return SqliteFileInspection(
        SqliteFileState.badBookkeeping,
        internalVersion: version,
        detail: '${rows.length} rows in $_versionTable',
      );
    }
    final signature = rows.single[_signatureField]?.toString();
    if (signature != idbSqfliteSignature) {
      return SqliteFileInspection(
        SqliteFileState.badBookkeeping,
        internalVersion: version,
        detail: 'signature $signature',
      );
    }
    if (rows.single[_versionField] is! int) {
      return SqliteFileInspection(
        SqliteFileState.badBookkeeping,
        internalVersion: version,
        detail: 'no version in $_versionTable',
      );
    }
    return SqliteFileInspection(SqliteFileState.ok, internalVersion: version);
  } catch (error) {
    return SqliteFileInspection(SqliteFileState.notADatabase, detail: '$error');
  } finally {
    await database?.close();
  }
}

/// Lets SQLite roll back the transaction a killed process left in the middle.
///
/// Such a process leaves its rollback journal ("hot"), and only a connection that may
/// write can roll it back: read only, every read fails with `SQLITE_READONLY_ROLLBACK`
/// (776), and the file would be taken for one that is not a database and set aside
/// (found by the kill tests). Rolling back is SQLite's own recovery, what any open
/// does; this opens the file with plain sqflite, which does nothing else (no version,
/// no hook), and reads one value. A file that is not a database fails here as it would
/// have anyway, and the inspection that follows says so.
///
/// Edge case E25 (docs/DESIGN.md, section 12): without it, a crash in the middle of a
/// commit cost a healthy database (set aside, repaired, and what the snapshot did not
/// have lost). Found by the kill test, which did it now and then; guarded by "a kill
/// in the middle of a transaction is rolled back at the next open, and the database is
/// kept".
Future<void> _rollBack(DatabaseFactory factory, String path) async {
  Database? database;
  try {
    database = await factory.openDatabase(
      path,
      options: OpenDatabaseOptions(singleInstance: false),
    );
    await database.rawQuery('PRAGMA user_version');
  } catch (_) {
    // The inspection that follows finds out what it is.
  } finally {
    await database?.close();
  }
}
