// Measures rebuild on SQLite: dart run tool/bench_rebuild.dart <entries> [files]
//
//   full     the database is empty and every file gets a record (the database was lost)
//   steady   nothing differs (the hourly reconcile of a healthy cache)
//   blocked  how long a lookup made while each runs waits
//   listing  with `files`, how long the data store takes to list that many real files
import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

Future<void> main(List<String> args) async {
  final n = int.parse(args[0]);
  sqfliteFfiInit();
  final dir = await Directory.systemTemp.createTemp('cellar_idb_bench_');
  var clock = DateTime.utc(2026, 11, 29);
  final store = await IdbFileMetadataStore.open(
    getIdbFactorySqflite(databaseFactoryFfi),
    '${dir.path}/meta.db',
    now: () => clock,
  );
  final written = DateTime.utc(2026, 1, 1);
  Stream<DataEntry> listing() => Stream.fromIterable(
    Iterable.generate(
      n,
      (i) => DataEntry(
        key: 'user/u1/${i.toString().padLeft(8, '0')}/abcdef0123456789',
        size: 1000 + i % 1000,
        modified: written,
      ),
    ),
  );

  Future<void> run(String label) async {
    clock = clock.add(const Duration(hours: 1));
    final watch = Stopwatch()..start();
    // A lookup made a moment after the rebuild starts: how long does it wait?
    final lookup = Future<void>.delayed(const Duration(milliseconds: 200)).then(
      (_) async {
        final asked = watch.elapsedMilliseconds;
        await store.get('files', 'user/u1/00000001/abcdef0123456789');
        return watch.elapsedMilliseconds - asked;
      },
    );
    final report = await store.rebuild('files', listing());
    final took = watch.elapsedMilliseconds;
    final waited = await lookup;
    stdout.writeln(
      '$label n=$n: ${(took / 1000).toStringAsFixed(1)} s, a lookup waited '
      '${(waited / 1000).toStringAsFixed(1)} s, rss '
      '${(ProcessInfo.currentRss / 1048576).round()} MB (max '
      '${(ProcessInfo.maxRss / 1048576).round()} MB), $report',
    );
  }

  await run('full  ');
  await run('steady');
  await store.close();
  stdout.writeln(
    'database file ${(File('${dir.path}/meta.db').lengthSync() / 1048576).round()} MB',
  );

  if (args.length > 1) {
    final files = int.parse(args[1]);
    final data = FileDataStore('${dir.path}/data');
    final watch = Stopwatch()..start();
    final one = Uint8List(1);
    for (var i = 0; i < files; i += 200) {
      await Future.wait([
        for (var j = i; j < i + 200 && j < files; j++)
          data.write(
            'user/u1/${j.toString().padLeft(8, '0')}/abcdef0123456789',
            one,
          ),
      ]);
    }
    final made = watch.elapsedMilliseconds;
    watch.reset();
    final listed = await data.list('');
    stdout.writeln(
      'listing ${listed.length} real files: ${(watch.elapsedMilliseconds / 1000).toStringAsFixed(1)} s '
      '(making them took ${(made / 1000).round()} s)',
    );
  }
  await dir.delete(recursive: true);
}
