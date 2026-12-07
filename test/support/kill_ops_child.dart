// Run by kill_test.dart as a separate process that the test kills.
//
//   dart run test/support/kill_ops_child.dart <directory> <seed>
//
// It writes, overwrites and deletes objects through a ComposedBackend, four at a time,
// and says on stdout what it starts ("s") and what was acknowledged ("a").
import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

/// The bytes of version [v] of an object: its length and every byte say which it is.
Uint8List content(int v) =>
    Uint8List.fromList(List.filled(200 + v % 300, v & 0xff));

Future<void> main(List<String> args) async {
  sqfliteFfiInit();
  final opened = await openSqliteMetadataStore(
    factory: databaseFactoryFfi,
    directory: args[0],
    name: 'meta.db',
  );
  final backend = await ComposedBackend.open(
    partition: 'files',
    data: FsShimDataStore('${args[0]}/data'),
    metadata: opened.store,
  );
  final random = Random(int.parse(args[1]));
  var version = int.parse(args[1]) * 100000;
  stdout.writeln('ready');
  // Four workers, each with keys of its own, so an operation on a key is never
  // overtaken by another on the same key.
  await Future.wait([
    for (var worker = 0; worker < 4; worker++)
      () async {
        while (true) {
          final key = 'w$worker/k${random.nextInt(6)}';
          if (random.nextInt(4) == 0) {
            stdout.writeln('s d $key');
            await backend.delete(key);
            stdout.writeln('a d $key');
          } else {
            final v = ++version;
            stdout.writeln('s w $key $v');
            await backend.write(
              key,
              content(v),
              WriteOptions(metadata: {'v': '$v'}),
            );
            stdout.writeln('a w $key $v');
          }
        }
      }(),
  ]);
}
