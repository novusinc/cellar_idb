// How long a write takes to be acknowledged, and so to be readable, alone and in
// bursts, on SQLite and real files:
//
//   dart run tool/bench_burst_latency.dart
//
// - a write of 1 KB with nothing else going on (p50 of 100);
// - 5, 10, 20 and 50 writes begun together: when the first, the median and the last of
//   them were acknowledged, as the median of 15 rounds;
// - a write begun 20 ms into a burst of 50: what a write waits for the burst before it.
//
// Run it before and after a change to how writes are committed or settled, on a machine
// doing nothing else, and alternate the two.
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

double q(List<double> v, double p) {
  v.sort();
  return v[((v.length - 1) * p).round()];
}

Future<void> main() async {
  sqfliteFfiInit();
  final dir = await Directory.systemTemp.createTemp('lat_');
  final store = await IdbFileMetadataStore.open(
    getIdbFactorySqflite(databaseFactoryFfi),
    '${dir.path}/meta.db',
  );
  final backend = await ComposedBackend.open(
    partition: 'files',
    data: FileDataStore('${dir.path}/data'),
    metadata: store,
    checkOnOpen: false,
  );
  await backend.repaired;
  final body = Uint8List(1024);
  var n = 0;
  String key() => 'i${(n++).toString().padLeft(8, '0')}/abcdef';
  final alone = <double>[];
  for (var i = 0; i < 100; i++) {
    final w = Stopwatch()..start();
    await backend.write(key(), body);
    alone.add(w.elapsedMicroseconds / 1000);
  }
  final out = StringBuffer('alone p50 ${q(alone, .5).toStringAsFixed(1)} |');
  for (final size in [5, 10, 20, 50]) {
    final firsts = <double>[], p50s = <double>[], lasts = <double>[];
    for (var round = 0; round < 15; round++) {
      final done = <double>[];
      final w = Stopwatch()..start();
      await Future.wait([
        for (var i = 0; i < size; i++)
          backend
              .write(key(), body)
              .then((_) => done.add(w.elapsedMicroseconds / 1000)),
      ]);
      firsts.add(q(done, 0));
      p50s.add(q(done, .5));
      lasts.add(q(done, 1));
    }
    out.write(
      ' $size: first ${q(firsts, .5).toStringAsFixed(0)} / p50 ${q(p50s, .5).toStringAsFixed(0)} / last ${q(lasts, .5).toStringAsFixed(0)} |',
    );
  }
  final during = <double>[];
  for (var round = 0; round < 15; round++) {
    final burst = Future.wait([
      for (var i = 0; i < 50; i++) backend.write(key(), body),
    ]);
    await Future<void>.delayed(const Duration(milliseconds: 20));
    final w = Stopwatch()..start();
    await backend.write(key(), body);
    during.add(w.elapsedMicroseconds / 1000);
    await burst;
  }
  out.write(
    ' write 20 ms into a burst of 50: ${q(during, .5).toStringAsFixed(0)}',
  );
  stdout.writeln(out);
  await backend.dispose();
  await store.close();
  await dir.delete(recursive: true);
}
