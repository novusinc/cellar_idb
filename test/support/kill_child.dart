// Run by kill_test.dart as a separate process that the test kills.
//
//   dart run test/support/kill_child.dart <directory> commit|rebuild
import 'dart:io';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb_sqlite.dart';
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
    await store.rebuild(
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
    stdout.writeln('rebuilt');
  }
  await store.close();
}
