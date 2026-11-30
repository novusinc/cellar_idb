// What a listing of a partition's files holds in memory, laid out as the
// application's keys are, one folder per file (`user/u1/<fileId>/<md5>`) or with a
// level of shards (`user/u1/<ab>/<fileId>/<md5>`, 256 of them):
//
//   dart run tool/bench_listing_memory.dart <files> whole|folders [sharded]
//
// `whole` lists the files the way a repair did before `DataStore.listInOrder`
// (`DataStore.list`, the whole listing, sorted, held). `folders` walks the folders in
// key order one at a time, holding only the names of the folders it is in, which is
// what `listInOrder` holds. Run each in a process of its own: what is reported is
// how much the process grew while the listing was taken and held.
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';

String mb(int bytes) => '${(bytes / 1048576).toStringAsFixed(1)} MB';

Future<void> main(List<String> args) async {
  final n = int.parse(args[0]);
  final mode = args[1];
  final sharded = args.length > 2 && args[2] == 'sharded';
  final dir = await Directory.systemTemp.createTemp('cellar_idb_listmem_');
  try {
    final files = FileDataStore(dir.path);
    final body = Uint8List(16);
    for (var i = 0; i < n; i++) {
      final id = i.toRadixString(16).padLeft(20, '0');
      final shard = sharded ? '${id.substring(18)}/' : '';
      await files.write(
        'user/u1/$shard$id/0123456789abcdef0123456789abcdef',
        body,
      );
    }
    for (var i = 0; i < 5; i++) {
      await Future<void>.delayed(const Duration(milliseconds: 200));
    }
    final before = ProcessInfo.currentRss;
    final watch = Stopwatch()..start();
    var count = 0;
    var largest = 0;
    Object? held;
    if (mode == 'whole') {
      final listing = await files.list('')
        ..sort((a, b) => a.key.compareTo(b.key));
      count = listing.length;
      held = listing;
    } else {
      Future<void> walk(Directory d) async {
        final names = <String>[];
        final dirs = <String>{};
        await for (final e in d.list(followLinks: false)) {
          final name = e.uri.pathSegments.lastWhere((s) => s.isNotEmpty);
          names.add(name);
          if (e is Directory) dirs.add(name);
        }
        if (names.length > largest) largest = names.length;
        // Key order: a folder sorts as its name and a slash.
        names.sort(
          (a, b) => (dirs.contains(a) ? '$a/' : a).compareTo(
            dirs.contains(b) ? '$b/' : b,
          ),
        );
        for (final name in names) {
          if (dirs.contains(name)) {
            await walk(Directory('${d.path}/$name'));
          } else {
            await File('${d.path}/$name').stat();
            count++;
          }
        }
      }

      await walk(Directory(dir.path));
    }
    final grew = ProcessInfo.currentRss - before;
    stdout.writeln(
      '${sharded ? 'sharded' : 'one folder per file'}, $mode: $count files in '
      '${watch.elapsedMilliseconds} ms; the process grew ${mb(grew)}'
      '${mode == 'folders' ? '; the largest folder held $largest names' : ''}'
      '${held == null ? '' : ''}',
    );
  } finally {
    await dir.delete(recursive: true);
  }
}
