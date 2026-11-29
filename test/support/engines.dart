import 'dart:io';

import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;
import 'package:test/test.dart';

/// A way to get a fresh database factory: the engines the store runs on in a test on
/// the VM. Real IndexedDB is the browser's, in `test/platform/web`.
class Engine {
  /// An engine named [name].
  const Engine(this.name, this.create);

  /// What the test group is called.
  final String name;

  /// A new, empty factory, and what to call when the test is over.
  final Future<(IdbFactory, Future<void> Function())> Function() create;
}

/// idb_shim's own engine, in memory (sembast): what every other package's tests use.
final Engine memoryEngine = Engine('memory', () async {
  return (newIdbFactoryMemory(), () async {});
});

/// SQLite through idb_sqflite and sqflite_common_ffi, in a temp directory.
final Engine sqliteEngine = Engine('sqlite', () async {
  sqfliteFfiInit();
  final dir = await Directory.systemTemp.createTemp('cellar_idb_');
  await databaseFactoryFfi.setDatabasesPath(dir.path);
  return (
    getIdbFactorySqflite(databaseFactoryFfi),
    () => dir.delete(recursive: true),
  );
});

/// Runs [body] once per engine, each in a group of its own.
void forEachEngine(void Function(Engine engine) body, {List<Engine>? engines}) {
  for (final engine in engines ?? [memoryEngine, sqliteEngine]) {
    group(engine.name, () => body(engine));
  }
}
