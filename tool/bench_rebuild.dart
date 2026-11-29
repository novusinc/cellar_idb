// Measures a rebuild on SQLite, and what the rest of the application waits meanwhile:
//
//   dart run tool/bench_rebuild.dart <entries> [page sizes, comma separated]
//       [pause ms] [load|quiet]
//
// For each page size, a database with no records is rebuilt from a listing of
// <entries> files. With `load` (the default) a client looks records up and commits new
// ones as fast as it is answered meanwhile; with `quiet` nothing else uses the
// database, which is the rebuild's own cost. Then the same partition is rebuilt again
// with nothing to change. The listing is made up: no file is read, so what this
// measures is the database alone (tool/bench_rebuild_cost.dart measures the files).
import 'dart:async';
import 'dart:io';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

String ms(int micros) => (micros / 1000).toStringAsFixed(1);

String spread(List<int> micros) {
  if (micros.isEmpty) return 'none';
  micros.sort();
  return 'p50 ${ms(micros[micros.length ~/ 2])}  p95 '
      '${ms(micros[micros.length * 95 ~/ 100])}  max ${ms(micros.last)} ms';
}

Future<void> main(List<String> args) async {
  final n = int.parse(args[0]);
  final sizes = [
    for (final size in (args.length > 1 ? args[1] : '50').split(','))
      int.parse(size),
  ];
  final pause = Duration(
    milliseconds: args.length > 2 ? int.parse(args[2]) : 0,
  );
  final load = args.length <= 3 || args[3] != 'quiet';
  sqfliteFfiInit();
  final written = DateTime.utc(2026, 1, 1);
  String key(int i) =>
      'user/u1/${i.toString().padLeft(8, '0')}/abcdef0123456789';
  List<DataEntry> listing() => [
    for (var i = 0; i < n; i++)
      DataEntry(key: key(i), size: 1000 + i % 1000, modified: written),
  ];

  for (final pageSize in sizes) {
    final dir = await Directory.systemTemp.createTemp('cellar_idb_bench_');
    var clock = DateTime.utc(2026, 11, 29);
    final store = await IdbFileMetadataStore.open(
      getIdbFactorySqflite(databaseFactoryFfi),
      '${dir.path}/meta.db',
      now: () => clock,
    );

    Future<void> run(String label) async {
      clock = clock.add(const Duration(hours: 1));
      final lookups = <int>[];
      final commits = <int>[];
      var done = false;
      final watch = Stopwatch()..start();
      final rebuild = store
          .rebuild(
            'files',
            Stream.fromIterable(listing()),
            pageSize: pageSize,
            pause: pause,
          )
          .whenComplete(() => done = true);
      // What the application does meanwhile: a lookup, then a commit, again and again.
      var i = 0;
      while (load && !done) {
        var t = Stopwatch()..start();
        await store.get('files', key(i % n));
        lookups.add(t.elapsedMicroseconds);
        t = Stopwatch()..start();
        await store.commit(
          'live',
          ObjectInfo(key: 'k${i % 500}', size: 1, lastModified: written),
        );
        commits.add(t.elapsedMicroseconds);
        i++;
      }
      final report = await rebuild;
      stdout.writeln(
        'page $pageSize ${label.padRight(6)} ${load ? 'load ' : 'quiet'} '
        'n=$n: ${(watch.elapsedMilliseconds / 1000).toStringAsFixed(1)} s '
        '(added ${report.added}, kept ${report.kept})'
        '${load ? '\n    a lookup meanwhile: ${spread(lookups)}\n'
                  '    a commit meanwhile: ${spread(commits)}' : ''}',
      );
    }

    await run('full');
    // A partition that is in line is walked again only once it is marked.
    await store.markRebuildNeeded('files');
    await run('steady');
    await store.close();
    await dir.delete(recursive: true);
  }
  stdout.writeln('max rss ${(ProcessInfo.maxRss / 1048576).round()} MB');
}
