// What the layout of an application's keys costs a partition: one folder for each file
// (`i<id>/<hash>`) or one name for each (`i<id>.<hash>`), through a ComposedBackend on
// SQLite and real files, and in the data store's own walk:
//
//   dart run tool/bench_key_layout.dart <entries>
//
// For each layout, with <entries> files of 1 KiB already in the partition:
//
// - the walk of the files in key order (`DataStore.listInOrder`), which is the listing a
//   repair and the sweep at every open make, and what it costs to resume it at 90%;
// - the first open of a partition with files and no database (every record made), and an
//   open of one in sync (the sweep at every open: a listing of every file and a look at
//   each record);
// - a write of a new id, a write of a changed hash for an id that has an entry (and the
//   listing of the id's entries and the delete of the old one that the application makes
//   after it), the look at an entry, the listing of one id's entries, and a delete;
// - the folders a delete leaves behind (`delete` removes a file, not its folder), and the
//   disk the partition uses.
//
// The files are laid down with `dart:io`, not through the backend, so a partition of
// 50,000 is filled in seconds; the first open then makes every record, which is a
// partition whose database was lost. Run it on a machine doing nothing else. The OS has
// the files in its cache, so these are warm figures; a start after a reboot reads them
// from the disk.
import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

/// A hash like the application's: 32 lowercase hex digits (an MD5).
String hashOf(int i) => i.toRadixString(16).padLeft(32, '0');

String idOf(int i) => i.toString().padLeft(8, '0');

String ms(int micros) =>
    (micros / 1000).toStringAsFixed(micros < 10000 ? 2 : 1);

String stats(List<int> micros) {
  micros.sort();
  return 'p50 ${ms(micros[micros.length ~/ 2])} ms, '
      'p95 ${ms(micros[micros.length * 95 ~/ 100])} ms (n=${micros.length})';
}

String seconds(Stopwatch watch) =>
    '${(watch.elapsedMicroseconds / 1e6).toStringAsFixed(2)} s';

Future<List<int>> timed(int n, Future<void> Function(int i) op) async {
  final out = <int>[];
  for (var i = 0; i < n; i++) {
    final watch = Stopwatch()..start();
    await op(i);
    out.add(watch.elapsedMicroseconds);
  }
  return out;
}

Future<int> countFolders(String path) async {
  var n = 0;
  await for (final entity in Directory(path).list(followLinks: false)) {
    if (entity is Directory) n++;
  }
  return n;
}

Future<void> main(List<String> args) async {
  final n = int.parse(args[0]);
  if (n < 2000) {
    stderr.writeln('use at least 2000 entries');
    exit(2);
  }
  sqfliteFfiInit();
  for (final flat in [false, true]) {
    final layout = flat
        ? 'one name (i<id>.<hash>)'
        : 'a folder a file (i<id>/<hash>)';
    stdout.writeln('== $layout, $n files');
    final dir = await Directory.systemTemp.createTemp('cellar_idb_layout_');
    try {
      String key(int id, int hash) => flat
          ? 'i${idOf(id)}.${hashOf(hash)}'
          : 'i${idOf(id)}/${hashOf(hash)}';
      final data = '${dir.path}/data';
      final body = Uint8List(1024)..fillRange(0, 1024, 7);
      final filling = Stopwatch()..start();
      Directory(data).createSync(recursive: true);
      for (var i = 0; i < n; i++) {
        final file = File('$data/${key(i, i)}');
        if (!flat) file.parent.createSync();
        file.writeAsBytesSync(body);
      }
      stdout.writeln('laid down in ${seconds(filling)}');

      // The walk alone.
      final walker = FileDataStore(data);
      for (var round = 0; round < 3; round++) {
        final watch = Stopwatch()..start();
        var count = 0;
        await for (final _ in walker.listInOrder()) {
          count++;
        }
        final whole = seconds(watch);
        final after = key(n * 9 ~/ 10, n * 9 ~/ 10);
        watch
          ..reset()
          ..start();
        var rest = 0;
        await for (final _ in walker.listInOrder(after: after)) {
          rest++;
        }
        stdout.writeln(
          'walk in key order: $count files in $whole; resumed after 90%: '
          '$rest files in ${seconds(watch)}',
        );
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
        return (store, backend);
      }

      // The first open: a database that was lost, every record made.
      var watch = Stopwatch()..start();
      var (store, backend) = await open();
      await backend.repaired;
      stdout.writeln('first open, every record made: ${seconds(watch)}');
      await backend.dispose();
      await store.close();

      // An open of a partition in sync: the sweep at every open.
      watch = Stopwatch()..start();
      (store, backend) = await open();
      final opened = seconds(watch);
      await backend.checked;
      stdout.writeln(
        'open in sync: $opened; its sweep (a listing of every file, a look at '
        'each record): ${seconds(watch)} from the start of the open',
      );

      // Operations, one at a time, on the partition at this size.
      final newIds = n + 1000;
      final write = await timed(
        100,
        (i) => backend.write(key(newIds + i, newIds + i), body),
      );
      stdout.writeln('write, a new id            ${stats(write)}');

      // The application's commit of a changed file: write the new entry, list the
      // id's entries, delete the old.
      final changed = await timed(50, (i) async {
        final id = 10 + i;
        await backend.write(key(id, n + 5000 + i), body);
        for (final info in await backend.list(
          'i${idOf(id)}${flat ? '.' : '/'}',
        )) {
          if (info.key != key(id, n + 5000 + i)) await backend.delete(info.key);
        }
      });
      stdout.writeln(
        'write, a changed hash, and the tidy-up   ${stats(changed)}',
      );

      // Ids are taken from ranges that do not meet: 10 to 59 changed, 100 on for the
      // looks, the first quarter of those for the listings, the middle for the deletes.
      final head = await timed(300, (i) async {
        final id = 100 + (i * 3) % (n ~/ 2);
        if (await backend.head(key(id, id)) == null) {
          throw StateError('no entry for ${key(id, id)}');
        }
      });
      stdout.writeln('head (an entry that is there)   ${stats(head)}');

      final prefix = await timed(300, (i) async {
        final id = 100 + (i * 2) % (n ~/ 4);
        final found = await backend.list('i${idOf(id)}${flat ? '.' : '/'}');
        if (found.length != 1) throw StateError('found ${found.length}');
      });
      stdout.writeln('list one id\'s entries       ${stats(prefix)}');

      String prefixOf(int id) => 'i${idOf(id)}${flat ? '.' : '/'}';
      final foldersBefore = flat ? 0 : await countFolders(data);
      final delete = await timed(
        100,
        (i) => backend.delete(key(n ~/ 2 + 200 + i, n ~/ 2 + 200 + i)),
      );
      stdout.writeln('delete                       ${stats(delete)}');
      final foldersAfterDeletes = flat ? 0 : await countFolders(data);

      // The application's `remove(id)`: list the id's entries and delete each one.
      final remove = await timed(100, (i) async {
        final id = n ~/ 2 + 400 + i;
        final found = await backend.list(prefixOf(id));
        if (found.length != 1) throw StateError('found ${found.length}');
        for (final info in found) {
          await backend.delete(info.key);
        }
      });
      stdout.writeln('remove an id (list, delete) ${stats(remove)}');
      final foldersAfterRemoves = flat ? 0 : await countFolders(data);

      // A whole prefix in one call: the folder of a folder-a-file key, or the entries
      // that begin `i<id>.`.
      final wipe = await timed(
        100,
        (i) => backend.deletePrefix(prefixOf(n ~/ 2 + 600 + i)),
      );
      stdout.writeln('deletePrefix of an id        ${stats(wipe)}');
      for (var i = 0; i < 100; i++) {
        final id = n ~/ 2 + 600 + i;
        if ((await backend.list(prefixOf(id))).isNotEmpty) {
          throw StateError('deletePrefix left entries under ${prefixOf(id)}');
        }
      }
      final foldersAfterWipes = flat ? 0 : await countFolders(data);
      await backend.dispose();
      await store.close();
      if (!flat) {
        stdout.writeln(
          'folders: $foldersBefore before; $foldersAfterDeletes after 100 deletes; '
          '$foldersAfterRemoves after 100 removes; $foldersAfterWipes after 100 '
          'deletePrefix (a delete leaves its folder, a deletePrefix of the folder '
          'takes it)',
        );
      }
      final du = await Process.run('du', ['-sk', data]);
      stdout.writeln(
        'disk used: ${(du.stdout as String).split('\t').first} KiB',
      );
    } finally {
      await dir.delete(recursive: true);
    }
  }
}
