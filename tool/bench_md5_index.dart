// What an index over the `md5` metadata key costs a write, and what a lookup by digest
// costs, through a ComposedBackend on SQLite and real files:
//
//   dart run tool/bench_md5_index.dart <entries>
//
// The partition is filled with <entries> files of 1 KiB, each written with its MD5 in its
// metadata (the way the application writes them), 50 at a time. Then:
//
// - a write of a new key, alone, 100 times (p50 and p95): the cost of a record and its
//   index rows;
// - a burst of 50 writes begun together, the whole of it;
// - a lookup of the keys that hold a digest (`withMd5`), for a digest that is there and
//   one that is not (the index is the only thing that answers it without reading every
//   record), and, for comparison, a listing of every record, which is what answering it
//   without the index would read.
//
// Run it on a machine doing nothing else. To compare with a layout without the index, run
// it at the commit before the index was added, with the lookup section removed.
import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

String keyOf(int i) => 'i${i.toString().padLeft(8, '0')}.${hexOf(i)}';

/// 32 hex digits that differ for every i, standing for an MD5.
String hexOf(int i) => i.toRadixString(16).padLeft(32, '0');

/// The same digest as the application writes it: base64 of the 16 raw bytes.
String md5Of(int i) {
  final bytes = Uint8List(16);
  var rest = i;
  for (var n = 15; n >= 0 && rest > 0; n--) {
    bytes[n] = rest & 0xff;
    rest >>= 8;
  }
  return base64.encode(bytes);
}

String ms(int micros) =>
    (micros / 1000).toStringAsFixed(micros < 10000 ? 2 : 1);

String stats(List<int> micros) {
  micros.sort();
  return 'p50 ${ms(micros[micros.length ~/ 2])} ms, '
      'p95 ${ms(micros[micros.length * 95 ~/ 100])} ms (n=${micros.length})';
}

Future<void> main(List<String> args) async {
  final n = int.parse(args[0]);
  sqfliteFfiInit();
  final dir = await Directory.systemTemp.createTemp('cellar_idb_md5_');
  try {
    final store = await IdbFileMetadataStore.open(
      getIdbFactorySqflite(databaseFactoryFfi),
      '${dir.path}/meta.db',
    );
    final backend = await ComposedBackend.open(
      partition: 'files',
      data: FileDataStore('${dir.path}/data'),
      metadata: store,
    );
    final body = Uint8List(1024)..fillRange(0, 1024, 7);
    Future<void> write(int i) => backend.write(
      keyOf(i),
      body,
      WriteOptions(metadata: {'md5': md5Of(i)}),
    );

    final filling = Stopwatch()..start();
    for (var i = 0; i < n; i += 50) {
      await Future.wait([for (var j = i; j < i + 50 && j < n; j++) write(j)]);
    }
    stdout.writeln(
      '== $n entries, each with its MD5 in its metadata '
      '(filled in ${(filling.elapsedMilliseconds / 1000).toStringAsFixed(1)} s)',
    );

    final alone = <int>[];
    for (var i = 0; i < 100; i++) {
      final watch = Stopwatch()..start();
      await write(n + i);
      alone.add(watch.elapsedMicroseconds);
    }
    stdout.writeln('write alone              ${stats(alone)}');

    final burst = Stopwatch()..start();
    await Future.wait([for (var i = 0; i < 50; i++) write(n + 1000 + i)]);
    stdout.writeln(
      'burst of 50 writes       ${ms(burst.elapsedMicroseconds)} ms',
    );

    // The lookups: a digest that is there (one key holds it), and one that is not.
    final found = <int>[];
    final missing = <int>[];
    for (var i = 0; i < 300; i++) {
      final id = (i * 7919) % n;
      var watch = Stopwatch()..start();
      final hits = await backend.withMd5(md5Of(id));
      found.add(watch.elapsedMicroseconds);
      if (hits.length != 1 || hits.single.key != keyOf(id)) {
        throw StateError('withMd5 found ${hits.map((h) => h.key)} for $id');
      }
      watch = Stopwatch()..start();
      if ((await backend.withMd5(md5Of(n * 4 + i))).isNotEmpty) {
        throw StateError('a digest that was never written was found');
      }
      missing.add(watch.elapsedMicroseconds);
    }
    // What the index replaces: reading every record to find the digest.
    final scanned = <int>[];
    for (var i = 0; i < 5; i++) {
      final watch = Stopwatch()..start();
      final all = await backend.list('');
      scanned.add(watch.elapsedMicroseconds);
      if (all.length < n) throw StateError('the scan found ${all.length}');
    }
    stdout.writeln('list of every record     ${stats(scanned)}');
    stdout.writeln('withMd5, a digest there  ${stats(found)}');
    stdout.writeln('withMd5, a digest absent ${stats(missing)}');
    await backend.dispose();
    await store.close();
  } finally {
    await dir.delete(recursive: true);
  }
}
