// Writes the fixture database of the idb_sqflite this package is pinned to:
//
//   dart run tool/make_fixture.dart test/fixtures/idb_sqflite_<ref>
//
// Run it when the pin in pubspec.yaml moves, commit what it writes, and the fixture test
// opens it (and every earlier one) with the code of that day: a release of
// idb_sqflite that cannot read what an earlier one wrote is found by a test, not by a
// user. Never regenerate a fixture of an earlier pin: its value is that an older
// release wrote it.
import 'dart:convert';
import 'dart:io';

import 'package:cellar/cellar.dart' show EvictionOrder;
import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;

Future<void> main(List<String> args) async {
  final out = Directory(args.single)..createSync(recursive: true);
  final path = '${out.absolute.path}/meta.db';
  for (final suffix in ['', '-journal', '-wal', '-shm']) {
    final f = File('$path$suffix');
    if (f.existsSync()) f.deleteSync();
  }
  sqfliteFfiInit();
  final store = await IdbFileMetadataStore.open(
    getIdbFactorySqflite(databaseFactoryFfi),
    path,
    useWindow: Duration.zero,
  );
  final base = DateTime.utc(2026, 1, 1);
  for (var i = 0; i < 60; i++) {
    final partition = i.isEven ? 'files' : 'previews';
    await store.commit(
      partition,
      ObjectInfo(
        key: 'user/u1/${i.toString().padLeft(3, '0')}',
        size: 100 + i * 7,
        lastModified: base.add(Duration(minutes: (i * 37) % 60)),
        contentType: i % 3 == 0 ? null : 'image/${i % 2 == 0 ? 'png' : 'jpeg'}',
        metadata: {'fileId': 'f$i', if (i % 5 == 0) 'kind': 'conversion'},
      ),
    );
    if (i % 4 == 0) {
      await store.patch(partition, 'user/u1/${i.toString().padLeft(3, '0')}', {
        'cellar.accessedAt':
            '${base.add(Duration(days: 1, minutes: i)).microsecondsSinceEpoch}',
        'cellar.accessCount': '${1 + i % 7}',
      });
    }
  }
  // A database in use: its partitions have been checked against their files.
  for (final partition in ['files', 'previews']) {
    final files = [
      for (final info in await store.list(partition, ''))
        DataEntry(key: info.key, size: info.size, modified: info.lastModified),
    ]..sort((a, b) => a.key.compareTo(b.key));
    await store.repair(partition, Stream.fromIterable(files));
  }
  final records = <Map<String, Object?>>[];
  for (final partition in ['files', 'previews']) {
    for (final info in await store.list(partition, '')) {
      records.add({
        'partition': partition,
        'key': info.key,
        'size': info.size,
        'lastModified': info.lastModified.microsecondsSinceEpoch,
        'contentType': info.contentType,
        'metadata': info.metadata,
      });
    }
  }
  records.sort(
    (a, b) => '${a['partition']}${a['key']}'.compareTo(
      '${b['partition']}${b['key']}',
    ),
  );
  final orders = <String, Map<String, List<String>>>{};
  for (final partition in ['files', 'previews']) {
    orders[partition] = {
      for (final order in EvictionOrder.values)
        order.name: [
          for (final info in await store.candidates(
            partitions: {partition},
            order: order,
            limit: 1000,
          ))
            info.key,
        ],
    };
  }
  File('${out.path}/expected.json').writeAsStringSync(
    const JsonEncoder.withIndent(' ').convert({
      // The layout of the records this fixture was written with: the test expects a
      // database of an earlier layout to be upgraded (a fixture with none is 1).
      'schema': IdbFileMetadataStore.schemaVersion,
      'records': records,
      'orders': orders,
      'totals': {
        for (final partition in ['files', 'previews'])
          partition: await store.totalBytes(partition: partition),
      },
    }),
  );
  await store.close();
  // ignore: avoid_print
  print('wrote ${records.length} records to ${out.path}');
}
