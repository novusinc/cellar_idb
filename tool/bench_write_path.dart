// What a write and a read cost through a ComposedBackend on SQLite and real files, alone
// and in a burst, and how many calls each makes to SQLite:
//
//   dart run tool/bench_write_path.dart [rounds]
//
// - a write and a read of 1 KB, 100 KB and 1 MB, one after another (p50, p95);
// - a burst: 50 writes of 1 KB begun together, as a screen of thumbnails arriving does
//   (the time for all of them, and each one's own);
// - the calls to SQLite a write makes, alone and in a burst of 50 (on iOS and Android each
//   call is a round trip over sqflite's platform channel), by method.
//
// Run it before and after a change to the write path, on a machine doing nothing else.
import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common/sqflite_logger.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

final Map<String, int> calls = {};
int totalCalls() => calls.values.fold(0, (a, b) => a + b);

String stats(List<int> micros) {
  micros.sort();
  String ms(int i) => (micros[i] / 1000).toStringAsFixed(2);
  return 'p50 ${ms(micros.length ~/ 2)} ms, '
      'p95 ${ms(micros.length * 95 ~/ 100)} ms';
}

Future<void> main(List<String> args) async {
  final rounds = args.isEmpty ? 200 : int.parse(args[0]);
  sqfliteFfiInit();
  final dir = await Directory.systemTemp.createTemp('cellar_idb_write_path_');
  try {
    // The logger is sqflite's one way to see each call it makes. It is marked
    // experimental; this is a measuring tool, not shipped code.
    // ignore: experimental_member_use
    final counting = SqfliteDatabaseFactoryLogger(
      databaseFactoryFfi,
      options: SqfliteLoggerOptions(
        type: SqfliteDatabaseFactoryLoggerType.invoke,
        log: (event) {
          final name = event is SqfliteLoggerInvokeEvent
              ? event.method
              : event.name;
          calls[name] = (calls[name] ?? 0) + 1;
        },
      ),
    );
    final store = await IdbFileMetadataStore.open(
      getIdbFactorySqflite(counting),
      '${dir.path}/meta.db',
    );
    final backend = await ComposedBackend.open(
      partition: 'files',
      data: FileDataStore('${dir.path}/data'),
      metadata: store,
    );
    await backend.repaired;
    String key(int i) => 'i${i.toString().padLeft(8, '0')}/abcdef';
    var next = 0;

    for (final size in [1024, 100 * 1024, 1024 * 1024]) {
      final body = Uint8List(size)..fillRange(0, size, 7);
      final writes = <int>[];
      final reads = <int>[];
      final count = size >= 1024 * 1024 ? rounds ~/ 4 : rounds;
      final keys = [for (var i = 0; i < count; i++) key(next++)];
      for (final k in keys) {
        final watch = Stopwatch()..start();
        await backend.write(k, body);
        writes.add(watch.elapsedMicroseconds);
      }
      for (final k in keys) {
        final watch = Stopwatch()..start();
        await backend.read(k);
        reads.add(watch.elapsedMicroseconds);
      }
      final label = size >= 1024 * 1024 ? '1 MB' : '${size ~/ 1024} KB';
      stdout.writeln('write ${label.padRight(6)} ${stats(writes)}');
      stdout.writeln('read  ${label.padRight(6)} ${stats(reads)}');
    }

    final small = Uint8List(1024);
    final bursts = <int>[];
    final each = <int>[];
    for (var b = 0; b < 10; b++) {
      final keys = [for (var i = 0; i < 50; i++) key(next++)];
      final watch = Stopwatch()..start();
      await Future.wait([
        for (final k in keys)
          () async {
            final own = Stopwatch()..start();
            await backend.write(k, small);
            each.add(own.elapsedMicroseconds);
          }(),
      ]);
      bursts.add(watch.elapsedMicroseconds);
    }
    stdout.writeln('burst of 50 writes, all: ${stats(bursts)}');
    stdout.writeln('burst of 50 writes, each: ${stats(each)}');

    Future<void> countCalls(
      String label,
      Future<void> Function() op,
      int n,
    ) async {
      await backend.flush();
      calls.clear();
      await op();
      await backend.flush();
      stdout.writeln(
        'calls, $label: ${(totalCalls() / n).toStringAsFixed(1)} a write $calls',
      );
    }

    await countCalls('one at a time', () async {
      for (var i = 0; i < 100; i++) {
        await backend.write(key(next++), small);
      }
    }, 100);
    await countCalls('in a burst of 50', () async {
      await Future.wait([
        for (var i = 0; i < 50; i++) backend.write(key(next++), small),
      ]);
    }, 50);

    await backend.dispose();
    await store.close();
  } finally {
    await dir.delete(recursive: true);
  }
}
