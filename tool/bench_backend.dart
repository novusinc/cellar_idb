// Measures a ComposedBackend on SQLite and real files:
//
//   dart run tool/bench_backend.dart <objects>
//
// what a write, an overwrite, a read and a delete cost with the journal, and what an
// open costs after a process was killed with work in hand.
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

String stats(List<int> micros) {
  micros.sort();
  String ms(int i) => (micros[i] / 1000).toStringAsFixed(2);
  return 'p50 ${ms(micros.length ~/ 2)} ms, p95 ${ms(micros.length * 95 ~/ 100)} ms';
}

Future<void> main(List<String> args) async {
  final n = int.parse(args[0]);
  sqfliteFfiInit();
  final dir = await Directory.systemTemp.createTemp('cellar_idb_bench_');
  final store = await IdbFileMetadataStore.open(
    getIdbFactorySqflite(databaseFactoryFfi),
    '${dir.path}/meta.db',
  );
  var backend = await ComposedBackend.open(
    partition: 'files',
    data: FileDataStore('${dir.path}/data'),
    metadata: store,
  );
  final body = Uint8List(1024);
  Future<List<int>> time(Future<void> Function(int i) op) async {
    final micros = <int>[];
    for (var i = 0; i < n; i++) {
      final watch = Stopwatch()..start();
      await op(i);
      micros.add(watch.elapsedMicroseconds);
    }
    return micros;
  }

  String key(int i) => 'user/u1/${i.toString().padLeft(8, '0')}/abcdef';
  stdout.writeln(
    'write     ${stats(await time((i) => backend.write(key(i), body)))}',
  );
  stdout.writeln(
    'overwrite ${stats(await time((i) => backend.write(key(i), body)))}',
  );
  stdout.writeln('read      ${stats(await time((i) => backend.read(key(i))))}');
  stdout.writeln('head      ${stats(await time((i) => backend.head(key(i))))}');
  stdout.writeln(
    'delete    ${stats(await time((i) => backend.delete(key(i))))}',
  );

  // What an open costs when the last process died with operations owed.
  for (var i = 0; i < n; i++) {
    await backend.write(key(i), body);
  }
  await backend.dispose();
  for (final owed in [0, 10, 100]) {
    for (var i = 0; i < owed; i++) {
      final staged = await FileDataStore('${dir.path}/data').stageBytes(body);
      await store.commitStaged(
        'files',
        ObjectInfo(
          key: key(i),
          size: staged.size,
          lastModified: staged.modified,
        ),
        staged: staged.id,
      );
    }
    final watch = Stopwatch()..start();
    backend = await ComposedBackend.open(
      partition: 'files',
      data: FileDataStore('${dir.path}/data'),
      metadata: store,
    );
    stdout.writeln(
      'open with $owed operations owed, $n objects: '
      '${(watch.elapsedMicroseconds / 1000).toStringAsFixed(1)} ms',
    );
    await backend.dispose();
  }
  await store.close();
  await dir.delete(recursive: true);
}
