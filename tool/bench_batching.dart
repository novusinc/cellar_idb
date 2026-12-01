// What grouping the operations that are not grouped yet would buy, through a
// ComposedBackend on SQLite and real files:
//
//   dart run tool/bench_batching.dart <entries>
//
// With <entries> files of 1 KiB in the partition:
//
// - deletes: 200 keys removed one after another (what a loop that awaits each delete does),
//   all at once, and a window of 8 and of 32 at a time. A delete is a journaled write, so
//   the ones in flight together are committed together (`Grouped`);
// - the notes of use: a burst of reads of keys not read in the last `useWindow` (a screen of
//   avatars opened for the first time), the time they take to return, the time a read made
//   at the end of the burst has to wait, and the time until the database is quiet again;
// - the look at a URL's entry: `head` of the key and the listing of the id's prefix, which is
//   how an entry whose digest is not known is found.
//
// Run it on a machine doing nothing else.
import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

String hashOf(int i) => i.toRadixString(16).padLeft(32, '0');
String idOf(int i) => i.toString().padLeft(8, '0');
String keyOf(int i) => 'i${idOf(i)}.${hashOf(i)}';

String ms(int micros) =>
    (micros / 1000).toStringAsFixed(micros < 10000 ? 2 : 1);

String stats(List<int> micros) {
  micros.sort();
  return 'p50 ${ms(micros[micros.length ~/ 2])} ms, '
      'p95 ${ms(micros[micros.length * 95 ~/ 100])} ms (n=${micros.length})';
}

/// Runs [op] for each of [items], at most [window] in flight at a time.
Future<void> windowed<T>(
  List<T> items,
  int window,
  Future<void> Function(T item) op,
) async {
  var next = 0;
  Future<void> worker() async {
    while (next < items.length) {
      await op(items[next++]);
    }
  }

  await Future.wait([for (var i = 0; i < window; i++) worker()]);
}

Future<void> main(List<String> args) async {
  final n = int.parse(args[0]);
  if (n < 5000) {
    // The runs read and delete keys in ranges of their own, up to 4,300.
    stderr.writeln('use at least 5000 entries');
    exit(2);
  }
  sqfliteFfiInit();
  final dir = await Directory.systemTemp.createTemp('cellar_idb_batching_');
  try {
    final data = '${dir.path}/data';
    Directory(data).createSync(recursive: true);
    final body = Uint8List(1024)..fillRange(0, 1024, 7);
    for (var i = 0; i < n; i++) {
      File('$data/${keyOf(i)}').writeAsBytesSync(body);
    }

    Future<(IdbFileMetadataStore, ComposedBackend)> open() async {
      final store = await IdbFileMetadataStore.open(
        getIdbFactorySqflite(databaseFactoryFfi),
        '${dir.path}/meta.db',
      );
      final backend = await ComposedBackend.open(
        partition: 'files',
        data: FileDataStore(data),
        metadata: store,
      );
      await backend.checked;
      return (store, backend);
    }

    // The first open makes every record.
    var (store, backend) = await open();
    await backend.repaired;
    await backend.dispose();
    await store.close();
    stdout.writeln('== $n entries');

    // ── Deletes ────────────────────────────────────────────────────────────
    const deletes = 200;
    var run = 0;
    for (final (label, window) in [
      ('one after another', 1),
      ('all at once', deletes),
      ('8 at a time', 8),
      ('32 at a time', 32),
    ]) {
      final runs = <int>[];
      for (var round = 0; round < 3; round++) {
        (store, backend) = await open();
        // Keys in a range of their own for each run, so every run deletes what is there
        // (100 to 2500 in all, below the keys the rest of the run reads).
        final first = 100 + run++ * deletes;
        final keys = [for (var i = 0; i < deletes; i++) keyOf(first + i)];
        final watch = Stopwatch()..start();
        await windowed(keys, window, backend.delete);
        runs.add(watch.elapsedMicroseconds);
        await backend.dispose();
        await store.close();
      }
      runs.sort();
      stdout.writeln(
        '${'delete $deletes, $label'.padRight(36)}'
        'median ${ms(runs[1])} ms  (runs ${runs.map(ms).join(' / ')})',
      );
    }

    // ── Notes of use ───────────────────────────────────────────────────────
    var burstIndex = 0;
    for (final burst in [10, 30, 100]) {
      burstIndex++;
      final returns = <int>[];
      final waits = <int>[];
      final quiet = <int>[];
      for (var round = 0; round < 5; round++) {
        // A new store: no key was noted in the last window.
        (store, backend) = await open();
        final keys = [
          for (var i = 0; i < burst; i++)
            keyOf(2600 + (burstIndex * 5 + round) * 100 + i),
        ];
        final watch = Stopwatch()..start();
        final handles = await Future.wait([
          for (final key in keys) backend.materialize(key),
        ]);
        returns.add(watch.elapsedMicroseconds);
        // A read made now waits for the writes in hand.
        final read = Stopwatch()..start();
        await backend.head(keyOf(1));
        waits.add(read.elapsedMicroseconds);
        // Until the database is quiet: a read that finds no write in front of it.
        var last = 1 << 30;
        while (true) {
          final probe = Stopwatch()..start();
          await backend.head(keyOf(3));
          final took = probe.elapsedMicroseconds;
          if (took < 600 && last < 600) break;
          last = took;
        }
        quiet.add(watch.elapsedMicroseconds);
        for (final handle in handles) {
          await handle.release();
        }
        await backend.dispose();
        await store.close();
      }
      stdout.writeln(
        '${'first reads of $burst keys at once'.padRight(36)}'
        'return ${stats(returns)}; a read after them waits '
        '${stats(waits)}; quiet after ${stats(quiet)}',
      );
    }

    // ── The look at an entry ───────────────────────────────────────────────
    (store, backend) = await open();
    final head = <int>[];
    final list = <int>[];
    for (var round = 0; round < 3; round++) {
      for (var i = 0; i < 300; i++) {
        final id = 10 + (i * 7) % (n ~/ 2) + n ~/ 2 - 10;
        var watch = Stopwatch()..start();
        if (await backend.head(keyOf(id)) == null) throw StateError('head');
        head.add(watch.elapsedMicroseconds);
        watch = Stopwatch()..start();
        if ((await backend.list('i${idOf(id)}.')).length != 1) {
          throw StateError('list');
        }
        list.add(watch.elapsedMicroseconds);
      }
    }
    stdout.writeln('${'head of an entry'.padRight(36)}${stats(head)}');
    stdout.writeln('${'list of its id\'s prefix'.padRight(36)}${stats(list)}');
    await backend.dispose();
    await store.close();
  } finally {
    await dir.delete(recursive: true);
  }
}
