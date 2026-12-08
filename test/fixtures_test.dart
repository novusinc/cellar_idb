import 'dart:convert';
import 'dart:io';

import 'package:cellar/cellar.dart' show EvictionOrder;
import 'package:cellar/cellar_lowlevel.dart' show ObjectInfo;
import 'package:cellar_idb/cellar_idb.dart' show md5MetadataKey;
import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;
import 'package:test/test.dart';

/// A database written by each release of `idb_sqflite` this package was pinned to must
/// open under the code of today with every record intact: `tool/make_fixture.dart`
/// writes one per pin, and this opens them all.
void main() {
  setUpAll(sqfliteFfiInit);

  final fixtures = [
    for (final entity in Directory('test/fixtures').listSync())
      if (entity is Directory) entity,
  ]..sort((a, b) => a.path.compareTo(b.path));

  test('there is a fixture for the idb_sqflite the pubspec pins', () {
    final pubspec = File('pubspec.yaml').readAsStringSync();
    final pin = RegExp(
      r'idb_sqflite:\s*\n\s*git:\s*\n\s*url: [^\n]+\n\s*ref: ([0-9a-f]+)',
    ).firstMatch(pubspec)!.group(1)!.substring(0, 7);
    expect(
      fixtures.map((d) => d.path.split('/').last),
      contains('idb_sqflite_$pin'),
      reason: 'run tool/make_fixture.dart test/fixtures/idb_sqflite_$pin',
    );
  });

  for (final fixture in fixtures) {
    final name = fixture.path.split('/').last;
    group(name, () {
      late Directory work;
      late OpenedMetadata opened;
      late Map<String, Object?> expected;

      setUp(() async {
        // Open a copy: a fixture is never changed.
        work = await Directory.systemTemp.createTemp('cellar_idb_fixture_');
        Directory('${work.path}/meta').createSync();
        File('${fixture.path}/meta.db').copySync('${work.path}/meta/meta.db');
        expected =
            jsonDecode(File('${fixture.path}/expected.json').readAsStringSync())
                as Map<String, Object?>;
        opened = await openSqliteMetadataStore(
          factory: databaseFactoryFfi,
          directory: work.path,
          name: 'meta.db',
        );
      });

      tearDown(() async {
        await opened.store.close();
        await work.delete(recursive: true);
      });

      test(
        'opens whole: nothing is set aside, and it is not a new database',
        () {
          expect(opened.isNew, isFalse, reason: opened.events.join('; '));
          expect(
            opened.events.map((e) => e.kind),
            [MetadataOpenEventKind.copiedBeforeUpgrade],
            reason: 'a file with nothing written down about it is copied first',
          );
        },
      );

      test('has every record, as it was written', () async {
        final records = (expected['records']! as List)
            .cast<Map<String, Object?>>();
        expect(records, isNotEmpty);
        for (final want in records) {
          final got = (await opened.store.get(
            want['partition']! as String,
            want['key']! as String,
          ))!;
          expect(got.size, want['size'], reason: '${want['key']}');
          expect(got.lastModified.microsecondsSinceEpoch, want['lastModified']);
          expect(got.contentType, want['contentType']);
          expect(got.metadata, want['metadata']);
        }
      });

      test('keeps its totals and passes its own check', () async {
        final totals = (expected['totals']! as Map).cast<String, int>();
        for (final entry in totals.entries) {
          expect(
            await opened.store.totalBytes(partition: entry.key),
            entry.value,
          );
        }
        expect(await opened.store.check(), isEmpty);
      });

      test(
        'takes a write and its note, and a delete, as a new database does',
        () async {
          final note = await opened.store.commitStaged(
            'files',
            ObjectInfo(
              key: 'new',
              size: 5,
              lastModified: DateTime.utc(2026, 6),
            ),
            staged: '1-a',
          );
          expect((await opened.store.owedOperations('files')).single.id, note);
          await opened.store.clearOperations([note]);
          expect(await opened.store.removeLogged('files', 'new'), isNotNull);
          final schema = (expected['schema'] as int?) ?? 1;
          if (schema < 2) {
            // Version 1 kept where its repairs stood under another name, which the
            // upgrade to version 2 drops: each partition is pending, and checked once.
            expect((await opened.store.repairState('files')).done, isFalse);
          } else {
            // A database of this layout in use: its partitions were checked against
            // their files, and the open leaves it so.
            expect((await opened.store.repairState('files')).done, isTrue);
          }
          expect(await opened.store.check(), isEmpty);
        },
      );

      test(
        'gets the digest index when it is opened, and a record written now is found by it',
        () async {
          expect(await opened.store.withMd5('files', 'AAA'), isEmpty);
          await opened.store.commit(
            'files',
            ObjectInfo(
              key: 'digested',
              size: 5,
              lastModified: DateTime.utc(2026, 6),
              metadata: const {md5MetadataKey: 'AAA'},
            ),
          );
          expect(
            [for (final f in await opened.store.withMd5('files', 'AAA')) f.key],
            ['digested'],
          );
        },
      );

      test('orders its records for eviction as it did', () async {
        final orders = (expected['orders']! as Map)
            .cast<String, Map<String, Object?>>();
        for (final partition in orders.entries) {
          for (final order in EvictionOrder.values) {
            final got = await opened.store.candidates(
              partitions: {partition.key},
              order: order,
              limit: 1000,
            );
            expect(
              got.map((i) => i.key).toList(),
              partition.value[order.name],
              reason: '${partition.key} $order',
            );
          }
        }
      });
    });
  }
}
