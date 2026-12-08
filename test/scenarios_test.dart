@TestOn('vm')
library;

import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:idb_sqflite/idb_sqflite.dart' show getIdbFactorySqflite;
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;
import 'package:test/test.dart';

import 'support/scenarios.dart';

/// The scenarios over files and SQLite, the database opened as the application does
/// (`openSqliteMetadataStore`: checked, set aside when damaged, a snapshot beside it).
///
///   CELLAR_IDB_SCENARIO_SEEDS=200 dart test test/scenarios_test.dart
void main() {
  setUpAll(sqfliteFfiInit);
  runScenarios(
    int.tryParse(Platform.environment['CELLAR_IDB_SCENARIO_SEEDS'] ?? '') ?? 6,
    _NativePlatform.create,
  );
}

/// A temp folder holding the partition's files, the SQLite file and its snapshot, and
/// the files an import moves in.
class _NativePlatform implements ScenarioPlatform {
  _NativePlatform(this._dir) : files = FsShimDataStore('${_dir.path}/data') {
    Directory(_imports).createSync(recursive: true);
  }

  static Future<ScenarioPlatform> create() async => _NativePlatform(
    await Directory.systemTemp.createTemp('cellar_idb_scenario_'),
  );

  final Directory _dir;

  @override
  final DataStore files;

  String get _path => '${_dir.path}/meta/meta.db';
  String get _imports => '${_dir.path}/imports';

  @override
  DataStore openData() => FsShimDataStore('${_dir.path}/data');

  @override
  Future<OpenedTab> openFirst(DateTime Function() now) async {
    final opened = await openSqliteMetadataStore(
      factory: databaseFactoryFfi,
      directory: _dir.path,
      name: 'meta.db',
      now: now,
    );
    return OpenedTab(
      opened.store,
      isNew: opened.isNew,
      writeSnapshot: opened.snapshotter.maybeWrite,
    );
  }

  @override
  Future<IdbFileMetadataStore> openOther(DateTime Function() now) =>
      IdbFileMetadataStore.open(
        getIdbFactorySqflite(databaseFactoryFfi),
        _path,
        now: now,
      );

  @override
  Future<void> deleteDatabase() => File(_path).delete();

  @override
  Future<bool> corruptDatabase() async {
    final file = File(_path);
    final bytes = file.readAsBytesSync();
    bytes.fillRange(0, min(4096, bytes.length), 0x41);
    file.writeAsBytesSync(bytes);
    return true;
  }

  @override
  Future<bool> deleteSnapshot() async {
    final snapshot = File('$_path.snapshot.gz');
    if (snapshot.existsSync()) snapshot.deleteSync();
    return true;
  }

  @override
  Future<String?> newImport(int v, Uint8List bytes) async {
    final source = File('$_imports/$v')..writeAsBytesSync(bytes);
    return source.path;
  }

  @override
  Future<Uint8List?> readStaged(String id) async {
    final file = File('${_dir.path}/data/.cellar_staged/$id');
    return file.existsSync() ? file.readAsBytesSync() : null;
  }

  @override
  Future<void> dispose() => _dir.delete(recursive: true);
}
