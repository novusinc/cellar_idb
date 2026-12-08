import 'dart:async';
// Run by kill_test.dart as a separate process that the test kills.
//
//   dart run test/support/kill_child.dart <directory> commit|repair|mid-transaction|hold-lock
import 'dart:io';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:sqflite_common/sqlite_api.dart' show OpenDatabaseOptions;
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

Future<void> main(List<String> args) async {
  sqfliteFfiInit();
  final opened = await openSqliteMetadataStore(
    factory: databaseFactoryFfi,
    directory: args[0],
    name: 'meta.db',
  );
  final store = opened.store;
  final written = DateTime.utc(2020);
  if (args[1] == 'hold-lock') {
    // Holds a repair's lock, and is killed while it holds it.
    await FileRepairLock(args[0]).run(
      'partition',
      until: Completer<void>().future,
      () async {
        stdout.writeln('held');
        await Future<void>.delayed(const Duration(hours: 1));
        return true;
      },
    );
  }
  if (args[1] == 'mid-transaction') {
    // Records committed, then a transaction left in the middle with its changes
    // already written to the file (a cache of one page makes SQLite spill them), so
    // that its rollback journal is "hot" when the process is killed.
    for (var i = 0; i < 20; i++) {
      await store.commit(
        'files',
        ObjectInfo(key: 'k$i', size: i + 1, lastModified: written),
      );
    }
    await store.close();
    final raw = await databaseFactoryFfi.openDatabase(
      '${args[0]}/meta/meta.db',
      options: OpenDatabaseOptions(singleInstance: false),
    );
    await raw.execute('CREATE TABLE IF NOT EXISTS scratch (b BLOB)');
    await raw.execute('PRAGMA cache_size = 1');
    await raw.execute('BEGIN IMMEDIATE');
    for (var i = 0; i < 200; i++) {
      await raw.rawInsert('INSERT INTO scratch VALUES (zeroblob(4096))');
    }
    stdout.writeln('in the middle');
    await Future<void>.delayed(const Duration(hours: 1));
  }
  if (args[1] == 'commit') {
    stdout.writeln('ready');
    for (var i = 0; ; i++) {
      await store.commit(
        'files',
        ObjectInfo(key: 'k$i', size: i + 1, lastModified: written),
      );
      stdout.writeln('committed $i');
    }
  } else {
    stdout.writeln('ready');
    // A database that was lost: every file needs its record back.
    await store.repair(
      'files',
      Stream.fromIterable([
        for (var i = 0; i < 40000; i++)
          DataEntry(
            key: 'f${i.toString().padLeft(6, '0')}',
            size: 3,
            modified: written,
          ),
      ]),
      onProgress: (state) => stdout.writeln('page ${state.soFar.added}'),
    );
    stdout.writeln('repaired');
  }
  await store.close();
}
