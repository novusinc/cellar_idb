import 'dart:io';

import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

import 'engines.dart';

/// SQLite through idb_sqflite and sqflite_common_ffi, in a temp directory.
final Engine sqliteEngine = Engine('sqlite', () async {
  sqfliteFfiInit();
  final dir = await Directory.systemTemp.createTemp('cellar_idb_');
  await databaseFactoryFfi.setDatabasesPath(dir.path);
  return (
    getIdbFactorySqflite(databaseFactoryFfi),
    () async {
      await dir.delete(recursive: true);
    },
  );
});
