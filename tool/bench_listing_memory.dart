// What a listing of a partition's files holds in memory, laid out as the
// application's keys are (`user/u1/<fileId>/<md5>`, a folder per file):
//
//   dart run tool/bench_listing_memory.dart <files>
//
// It writes the files, then lists them the way a repair does (`DataStore.list`, the
// whole listing, sorted) and reports how much the process grew while the listing was
// held. Then it walks the same folders one at a time, holding one folder's names, which
// is what an ordered listing that streams would hold.
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';

String mb(int bytes) => '${(bytes / 1048576).toStringAsFixed(1)} MB';

Future<void> main(List<String> args) async {
  final n = int.parse(args[0]);
  final dir = await Directory.systemTemp.createTemp('cellar_idb_listmem_');
  try {
    final files = FileDataStore(dir.path);
    final body = Uint8List(16);
    for (var i = 0; i < n; i++) {
      final id = i.toRadixString(16).padLeft(20, '0');
      await files.write('user/u1/$id/0123456789abcdef0123456789abcdef', body);
    }
    // Let what the writes left settle.
    for (var i = 0; i < 5; i++) {
      await Future<void>.delayed(const Duration(milliseconds: 200));
    }
    final before = ProcessInfo.currentRss;
    final watch = Stopwatch()..start();
    final listing = await files.list('')
      ..sort((a, b) => a.key.compareTo(b.key));
    final listed = watch.elapsedMilliseconds;
    final held = ProcessInfo.currentRss;
    stdout.writeln(
      'whole listing of $n files, sorted: ${listing.length} entries in '
      '$listed ms; the process grew ${mb(held - before)} '
      '(${((held - before) / n).round()} bytes a file)',
    );

    // One folder at a time: the most it holds is the largest folder's names.
    var largest = 0;
    var walked = 0;
    final w2 = Stopwatch()..start();
    Future<void> walk(Directory d) async {
      final names = <String>[];
      final dirs = <String>{};
      await for (final e in d.list(followLinks: false)) {
        final name = e.uri.pathSegments.lastWhere((s) => s.isNotEmpty);
        names.add(name);
        if (e is Directory) dirs.add(name);
      }
      if (names.length > largest) largest = names.length;
      names.sort();
      for (final name in names) {
        if (dirs.contains(name)) {
          await walk(Directory('${d.path}/$name'));
        } else {
          walked++;
        }
      }
    }

    await walk(Directory(dir.path));
    stdout.writeln(
      'one folder at a time: $walked files in ${w2.elapsedMilliseconds} ms; '
      'the largest folder held $largest names',
    );
    stdout.writeln('the listing is still held: ${listing.length}');
  } finally {
    await dir.delete(recursive: true);
  }
}
