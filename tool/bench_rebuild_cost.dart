// What a rebuild costs, and where the time goes, over real files:
//
//   dart run tool/bench_rebuild_cost.dart <files>
//
// It writes <files> files into a folder, then measures, with nothing else running:
//
// - listing the files (the only file work a rebuild does: one directory walk, and a
//   look at each file's size and time), and sorting the listing;
// - a rebuild of a database that was lost (every record to make), and one of a
//   database in sync (nothing to change), each with the listing and without it;
// - rebuilds where 1%, 10% and 50% of the records are missing: the work that grows
//   with what there is to put right;
// - how many calls each operation makes to SQLite. On iOS and Android each call is a
//   round trip over sqflite's platform channel (sqflite_common_ffi makes it a message
//   to a background isolate instead); a transaction's commit is one of them, and is
//   where the disk is flushed.
import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common/sqflite_logger.dart';
import 'package:sqflite_common/sqlite_api.dart' show DatabaseFactory;
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

String seconds(Stopwatch watch) =>
    '${(watch.elapsedMicroseconds / 1e6).toStringAsFixed(2)} s';

/// Calls made to SQLite, by kind.
final Map<String, int> calls = {};

int totalCalls() => calls.values.fold(0, (a, b) => a + b);

Future<void> main(List<String> args) async {
  final n = int.parse(args[0]);
  sqfliteFfiInit();
  final dir = await Directory.systemTemp.createTemp('cellar_idb_cost_');
  try {
    final files = FileDataStore('${dir.path}/data');
    String key(int i) => 'user/u1/${i.toString().padLeft(8, '0')}/0123abcd';
    final body = Uint8List(1024);
    var watch = Stopwatch()..start();
    for (var i = 0; i < n; i++) {
      await files.write(key(i), body);
    }
    stdout.writeln('wrote $n files of 1 KiB in ${seconds(watch)}');

    // ── The files ──────────────────────────────────────────────────────────────
    late List<DataEntry> listing;
    for (var run = 0; run < 3; run++) {
      watch = Stopwatch()..start();
      listing = await files.list('');
      final listed = watch.elapsedMicroseconds;
      listing.sort((a, b) => a.key.compareTo(b.key));
      stdout.writeln(
        'list: ${(listed / 1e6).toStringAsFixed(2)} s, then sort: '
        '${((watch.elapsedMicroseconds - listed) / 1e6).toStringAsFixed(3)} s',
      );
    }
    Stream<DataEntry> listed() async* {
      final entries = await files.list('')
        ..sort((a, b) => a.key.compareTo(b.key));
      yield* Stream.fromIterable(entries);
    }

    // ── The database ───────────────────────────────────────────────────────────
    // The logger is sqflite's one way to see each call it makes (each would cross the
    // platform channel on a phone). It is marked experimental; this is a measuring
    // tool, not shipped code.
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
    var db = 0;
    Future<IdbFileMetadataStore> newStore(DatabaseFactory factory) =>
        IdbFileMetadataStore.open(
          getIdbFactorySqflite(factory),
          '${dir.path}/meta${db++}.db',
        );

    Future<void> time(
      String label,
      Future<RebuildReport> Function() rebuild,
    ) async {
      final watch = Stopwatch()..start();
      final report = await rebuild();
      stdout.writeln('${label.padRight(44)} ${seconds(watch)}  $report');
    }

    // A database that was lost: every record is made.
    var store = await newStore(databaseFactoryFfi);
    await time(
      'lost database, with the listing',
      () => store.rebuild('files', listed()),
    );
    await store.close();
    store = await newStore(databaseFactoryFfi);
    await time(
      'lost database, the database alone',
      () => store.rebuild('files', Stream.fromIterable(listing)),
    );

    // In sync: nothing to change.
    await store.markRebuildNeeded('files');
    await time(
      'in sync, with the listing',
      () => store.rebuild('files', listed()),
    );
    await store.markRebuildNeeded('files');
    await time(
      'in sync, the database alone',
      () => store.rebuild('files', Stream.fromIterable(listing)),
    );

    // Some records missing: what grows with what there is to put right.
    for (final percent in [1, 10, 50]) {
      final every = 100 ~/ percent;
      for (var i = 0; i < n; i += every) {
        await store.remove('files', key(i));
      }
      await store.markRebuildNeeded('files');
      await time(
        '$percent% of the records missing, the database alone',
        () => store.rebuild('files', Stream.fromIterable(listing)),
      );
    }

    // The other ways out of sync: files gone (records dropped), and files whose size
    // changed (records corrected). Each is put back as it was after.
    for (final percent in [1, 10, 50]) {
      final every = 100 ~/ percent;
      final gone = [
        for (var i = 0; i < listing.length; i++)
          if (i % every != 0) listing[i],
      ];
      await store.markRebuildNeeded('files');
      await time(
        '$percent% of the files gone, the database alone',
        () => store.rebuild('files', Stream.fromIterable(gone)),
      );
      await store.markRebuildNeeded('files');
      await store.rebuild('files', Stream.fromIterable(listing));
    }
    for (final percent in [1, 10, 50]) {
      final every = 100 ~/ percent;
      final resized = [
        for (var i = 0; i < listing.length; i++)
          i % every == 0
              ? DataEntry(
                  key: listing[i].key,
                  size: listing[i].size + 1,
                  modified: listing[i].modified,
                )
              : listing[i],
      ];
      await store.markRebuildNeeded('files');
      await time(
        '$percent% of the sizes changed, the database alone',
        () => store.rebuild('files', Stream.fromIterable(resized)),
      );
      await store.markRebuildNeeded('files');
      await store.rebuild('files', Stream.fromIterable(listing));
    }

    // The look in turn of a timed pass (and of an open): the next 256 records, and a
    // look at each one's file.
    final looks = <int>[];
    for (var pass = 0; pass < 20; pass++) {
      final watch = Stopwatch()..start();
      for (final info in await store.nextToCheck('files', 256)) {
        await files.exists(info.key);
      }
      looks.add(watch.elapsedMicroseconds);
    }
    looks.sort();
    stdout.writeln(
      'a look in turn at 256 records and their files: '
      'p50 ${(looks[10] / 1000).toStringAsFixed(1)} ms, '
      'max ${(looks.last / 1000).toStringAsFixed(1)} ms',
    );
    await store.close();

    // ── Calls to SQLite ────────────────────────────────────────────────────────
    store = await newStore(counting);
    calls.clear();
    await store.rebuild('files', Stream.fromIterable(listing));
    final lostCalls = totalCalls();
    final lostKinds = Map.of(calls);
    calls.clear();
    await store.markRebuildNeeded('files');
    await store.rebuild('files', Stream.fromIterable(listing));
    final steadyCalls = totalCalls();
    stdout
      ..writeln(
        'calls, lost database: $lostCalls '
        '(${(lostCalls / n).toStringAsFixed(2)} a record) $lostKinds',
      )
      ..writeln(
        'calls, in sync: $steadyCalls '
        '(${(steadyCalls / n).toStringAsFixed(3)} a record)',
      );

    final data = FileDataStore('${dir.path}/backend');
    final backend = await ComposedBackend.open(
      partition: 'live',
      data: data,
      metadata: store,
    );
    await backend.rebuilt;
    Future<void> count(
      String label,
      int times,
      Future<void> Function(int i) op,
    ) async {
      await backend.flush();
      calls.clear();
      for (var i = 0; i < times; i++) {
        await op(i);
      }
      await backend.flush();
      stdout.writeln(
        'calls, $label: ${(totalCalls() / times).toStringAsFixed(1)} each '
        '$calls',
      );
    }

    await count('write', 100, (i) => backend.write('k$i', body));
    await count('lookup (head)', 100, (i) async {
      await backend.head('k$i');
    });
    await count('read (and the use it notes)', 100, (i) async {
      await backend.read('k$i');
    });
    await count('delete', 100, (i) => backend.delete('k$i'));
    await backend.dispose();
    await store.close();
  } finally {
    await dir.delete(recursive: true);
  }
}
