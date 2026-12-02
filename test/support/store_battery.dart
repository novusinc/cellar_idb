import 'dart:async';

import 'package:cellar/cellar.dart' show EvictionOrder, EvictionPolicy;
import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_shim/idb_shim.dart';
import 'package:test/test.dart';

import 'counting_idb.dart';
import 'engines.dart';

/// The base of every time in these tests, so that a time is readable.
final DateTime t0 = DateTime.utc(2026, 11, 29, 12);

DateTime at(int seconds) => t0.add(Duration(seconds: seconds));

ObjectInfo info(
  String key, {
  int size = 10,
  int written = 0,
  String? contentType,
  Map<String, String> metadata = const {},
}) => ObjectInfo(
  key: key,
  size: size,
  lastModified: at(written),
  contentType: contentType,
  metadata: metadata,
);

/// The contract of [IdbFileMetadataStore], run on one engine.
void runStoreBattery(Engine engine) {
  {
    late IdbFactory factory;
    late Future<void> Function() cleanUp;
    late IdbFileMetadataStore store;
    var now = t0;
    final errors = <Object>[];

    setUp(() async {
      (factory, cleanUp) = await engine.create();
      now = t0;
      errors.clear();
      store = await IdbFileMetadataStore.open(
        factory,
        'meta.db',
        now: () => now,
        onError: (error, _) => errors.add(error),
      );
    });

    tearDown(() async {
      await store.close();
      await cleanUp();
    });

    group('records', () {
      test('a committed record is read back whole', () async {
        await store.commit(
          'files',
          info(
            'u/a',
            size: 42,
            written: 5,
            contentType: 'image/png',
            metadata: {'fileId': 'f1', 'kind': 'conversion'},
          ),
        );
        final got = (await store.get('files', 'u/a'))!;
        expect(got.key, 'u/a');
        expect(got.size, 42);
        expect(got.lastModified, at(5));
        expect(got.contentType, 'image/png');
        expect(got.metadata, {'fileId': 'f1', 'kind': 'conversion'});
      });

      test(
        'a missing record is null, and so is the same key in another partition',
        () async {
          await store.commit('files', info('k'));
          expect(await store.get('files', 'nope'), isNull);
          expect(await store.get('other', 'k'), isNull);
        },
      );

      test('a record has no use fields until it is used', () async {
        await store.commit('files', info('k'));
        final got = (await store.get('files', 'k'))!;
        expect(
          got.metadata.keys.where((k) => k.startsWith('cellar.')),
          isEmpty,
        );
      });

      test('commit replaces the record of the same key', () async {
        await store.commit('files', info('k', size: 10, contentType: 'a/b'));
        await store.commit('files', info('k', size: 25, written: 9));
        final got = (await store.get('files', 'k'))!;
        expect(got.size, 25);
        expect(got.lastModified, at(9));
        expect(got.contentType, isNull);
      });

      test('the use of a copied object travels in its metadata', () async {
        await store.commit(
          'files',
          info(
            'k',
            written: 1,
            metadata: {
              'cellar.accessedAt': '${at(50).microsecondsSinceEpoch}',
              'cellar.accessCount': '4',
              'mine': 'x',
            },
          ),
        );
        final got = (await store.get('files', 'k'))!;
        expect(
          got.metadata['cellar.accessedAt'],
          '${at(50).microsecondsSinceEpoch}',
        );
        expect(got.metadata['cellar.accessCount'], '4');
        expect(got.metadata['mine'], 'x');
      });

      test(
        'list returns the keys that start with the prefix, in one partition',
        () async {
          await store.commit('files', info('a/1'));
          await store.commit('files', info('a/2'));
          await store.commit('files', info('ab'));
          await store.commit('files', info('b/1'));
          await store.commit('other', info('a/9'));
          List<String> keys(List<ObjectInfo> l) =>
              (l.map((i) => i.key).toList()..sort());
          expect(keys(await store.list('files', 'a/')), ['a/1', 'a/2']);
          expect(keys(await store.list('files', 'a')), ['a/1', 'a/2', 'ab']);
          expect(keys(await store.list('files', '')), [
            'a/1',
            'a/2',
            'ab',
            'b/1',
          ]);
          expect(keys(await store.list('other', '')), ['a/9']);
          expect(await store.list('files', 'zzz'), isEmpty);
        },
      );

      test(
        'remove deletes one record, and a missing one is not an error',
        () async {
          await store.commit('files', info('a'));
          await store.commit('files', info('b'));
          await store.remove('files', 'a');
          await store.remove('files', 'a');
          expect(await store.get('files', 'a'), isNull);
          expect(await store.get('files', 'b'), isNotNull);
        },
      );

      test(
        'removePrefix deletes what starts with the prefix and nothing else',
        () async {
          await store.commit('files', info('a/1', size: 1));
          await store.commit('files', info('a/2', size: 2));
          await store.commit('files', info('ab', size: 4));
          await store.commit('other', info('a/1', size: 8));
          await store.removePrefix('files', 'a/');
          expect((await store.list('files', '')).map((i) => i.key), ['ab']);
          expect(await store.get('other', 'a/1'), isNotNull);
          expect(await store.totalBytes(partition: 'files'), 4);
          expect(await store.count('files'), 1);
        },
      );

      test('patch sets and removes the caller\'s metadata', () async {
        await store.commit('files', info('k', metadata: {'a': '1', 'b': '2'}));
        await store.patch('files', 'k', {'a': null, 'c': '3'});
        expect((await store.get('files', 'k'))!.metadata, {'b': '2', 'c': '3'});
      });

      test(
        'patch of a record that is not there throws FileNotFoundError',
        () async {
          await expectLater(
            store.patch('files', 'nope', {'a': '1'}),
            throwsA(isA<FileNotFoundError>()),
          );
        },
      );

      test('patch of the two use keys sets the use fields', () async {
        await store.commit('files', info('k', written: 1));
        await store.patch('files', 'k', {
          'cellar.accessedAt': '${at(30).microsecondsSinceEpoch}',
          'cellar.accessCount': '7',
        });
        final got = (await store.get('files', 'k'))!;
        expect(
          got.metadata['cellar.accessedAt'],
          '${at(30).microsecondsSinceEpoch}',
        );
        expect(got.metadata['cellar.accessCount'], '7');
        expect(
          (await store.candidates(
            partitions: {'files'},
            order: EvictionOrder.leastFrequentlyUsed,
            limit: 1,
          )).single.key,
          'k',
        );
      });
    });

    group('totals', () {
      test(
        'they follow commits, overwrites and removes in one partition',
        () async {
          expect(await store.totalBytes(partition: 'files'), 0);
          await store.commit('files', info('a', size: 10));
          await store.commit('files', info('b', size: 5));
          expect(await store.totalBytes(partition: 'files'), 15);
          expect(await store.count('files'), 2);
          await store.commit('files', info('a', size: 30));
          expect(await store.totalBytes(partition: 'files'), 35);
          expect(await store.count('files'), 2);
          await store.remove('files', 'b');
          expect(await store.totalBytes(partition: 'files'), 30);
          expect(await store.count('files'), 1);
        },
      );

      test('a partition has its own, and no partition adds them all', () async {
        await store.commit('files', info('a', size: 10));
        await store.commit('other', info('a', size: 7));
        expect(await store.totalBytes(partition: 'files'), 10);
        expect(await store.totalBytes(partition: 'other'), 7);
        expect(await store.totalBytes(), 17);
      });

      test(
        'under a prefix they are the sum of the records that match',
        () async {
          await store.commit('files', info('a/1', size: 1));
          await store.commit('files', info('a/2', size: 2));
          await store.commit('files', info('b/1', size: 4));
          expect(await store.totalBytes(partition: 'files', prefix: 'a/'), 3);
          expect(await store.totalBytes(partition: 'files', prefix: 'b'), 4);
          expect(await store.totalBytes(prefix: 'a/'), 3);
        },
      );
    });

    group('candidates', () {
      Future<List<String>> keys(
        EvictionOrder order, {
        Set<String> partitions = const {'files'},
        String prefix = '',
        int limit = 100,
        int skip = 0,
      }) async => (await store.candidates(
        partitions: partitions,
        prefix: prefix,
        order: order,
        limit: limit,
        skip: skip,
      )).map((i) => i.key).toList();

      test('oldest written goes first', () async {
        await store.commit('files', info('c', written: 3));
        await store.commit('files', info('a', written: 1));
        await store.commit('files', info('b', written: 2));
        expect(await keys(EvictionOrder.oldestWritten), ['a', 'b', 'c']);
      });

      test('a tie is broken by key', () async {
        await store.commit('files', info('b', written: 1));
        await store.commit('files', info('a', written: 1));
        await store.commit('files', info('c', written: 1));
        expect(await keys(EvictionOrder.oldestWritten), ['a', 'b', 'c']);
        expect(await keys(EvictionOrder.leastRecentlyUsed), ['a', 'b', 'c']);
      });

      test('least recently used counts the later of written and read', () async {
        await store.commit('files', info('a', written: 1));
        await store.commit('files', info('b', written: 2));
        await store.commit('files', info('c', written: 3));
        // a is read last: it moves to the end.
        await store.noteUse('files', 'a', at(10));
        expect(await keys(EvictionOrder.leastRecentlyUsed), ['b', 'c', 'a']);
        // A read earlier than the write changes nothing about the order of use.
        await store.noteUse('files', 'c', at(0));
        expect(await keys(EvictionOrder.leastRecentlyUsed), ['b', 'c', 'a']);
      });

      test('least frequently used goes by count, then by last use', () async {
        await store.commit('files', info('a', written: 1));
        await store.commit('files', info('b', written: 2));
        await store.commit('files', info('c', written: 3));
        // The window is a minute, so uses a minute apart each count.
        for (var i = 0; i < 3; i++) {
          await store.noteUse('files', 'a', at(100 + i * 60));
        }
        await store.noteUse('files', 'b', at(100));
        expect(await keys(EvictionOrder.leastFrequentlyUsed), ['c', 'b', 'a']);
      });

      test('skip and limit page through the order', () async {
        for (var i = 0; i < 6; i++) {
          await store.commit('files', info('k$i', written: i));
        }
        expect(await keys(EvictionOrder.oldestWritten, limit: 2), ['k0', 'k1']);
        expect(await keys(EvictionOrder.oldestWritten, limit: 2, skip: 2), [
          'k2',
          'k3',
        ]);
        expect(await keys(EvictionOrder.oldestWritten, limit: 10, skip: 5), [
          'k5',
        ]);
        expect(await keys(EvictionOrder.oldestWritten, skip: 6), isEmpty);
        expect(await keys(EvictionOrder.oldestWritten, limit: 0), isEmpty);
      });

      test('a prefix keeps only what starts with it', () async {
        await store.commit('files', info('a/1', written: 1));
        await store.commit('files', info('b/1', written: 2));
        await store.commit('files', info('a/2', written: 3));
        expect(await keys(EvictionOrder.oldestWritten, prefix: 'a/'), [
          'a/1',
          'a/2',
        ]);
        expect(
          await keys(
            EvictionOrder.oldestWritten,
            prefix: 'a/',
            limit: 1,
            skip: 1,
          ),
          ['a/2'],
        );
      });

      test('several partitions are merged into one order', () async {
        await store.commit('files', info('f1', written: 1));
        await store.commit('files', info('f3', written: 3));
        await store.commit('other', info('o2', written: 2));
        await store.commit('other', info('o4', written: 4));
        expect(
          await keys(
            EvictionOrder.oldestWritten,
            partitions: {'files', 'other'},
          ),
          ['f1', 'o2', 'f3', 'o4'],
        );
        expect(
          await keys(
            EvictionOrder.oldestWritten,
            partitions: {'files', 'other'},
            limit: 2,
            skip: 1,
          ),
          ['o2', 'f3'],
        );
      });

      test('a partition with nothing in it gives nothing', () async {
        expect(await keys(EvictionOrder.leastRecentlyUsed), isEmpty);
      });

      test(
        'what it returns carries the use as cellar\'s policies read it',
        () async {
          await store.commit('files', info('a', written: 1));
          await store.noteUse('files', 'a', at(20));
          final got = (await store.candidates(
            partitions: {'files'},
            order: EvictionOrder.leastRecentlyUsed,
            limit: 1,
          )).single;
          expect(
            got.metadata['cellar.accessedAt'],
            '${at(20).microsecondsSinceEpoch}',
          );
          expect(got.metadata['cellar.accessCount'], '1');
          // The policy of cellar's own ranks it as the store does.
          expect(
            EvictionPolicy.leastRecentlyUsed.compare(
              got,
              info('x', written: 5),
            ),
            greaterThan(0),
          );
        },
      );
    });

    group('noteUse', () {
      test('moves the last use forward and counts it', () async {
        await store.commit('files', info('k', written: 1));
        await store.noteUse('files', 'k', at(10));
        final got = (await store.get('files', 'k'))!;
        expect(
          got.metadata['cellar.accessedAt'],
          '${at(10).microsecondsSinceEpoch}',
        );
        expect(got.metadata['cellar.accessCount'], '1');
      });

      test('a second use inside the window is not written', () async {
        await store.commit('files', info('k', written: 1));
        await store.noteUse('files', 'k', at(10));
        await store.noteUse('files', 'k', at(40));
        final got = (await store.get('files', 'k'))!;
        expect(got.metadata['cellar.accessCount'], '1');
        expect(
          got.metadata['cellar.accessedAt'],
          '${at(10).microsecondsSinceEpoch}',
        );
      });

      test('a use after the window is', () async {
        await store.commit('files', info('k', written: 1));
        await store.noteUse('files', 'k', at(10));
        await store.noteUse('files', 'k', at(70));
        final got = (await store.get('files', 'k'))!;
        expect(got.metadata['cellar.accessCount'], '2');
        expect(
          got.metadata['cellar.accessedAt'],
          '${at(70).microsecondsSinceEpoch}',
        );
      });

      test('the last use never moves back', () async {
        await store.commit('files', info('k', written: 1));
        await store.noteUse('files', 'k', at(100));
        await store.noteUse('files', 'k', at(10));
        expect(
          (await store.get('files', 'k'))!.metadata['cellar.accessedAt'],
          '${at(100).microsecondsSinceEpoch}',
        );
      });

      test(
        'the uses of keys noted together are committed together, not one transaction for each',
        () async {
          final counting = CountingIdbFactory(factory);
          final counted = await IdbFileMetadataStore.open(
            counting,
            'counted.db',
          );
          try {
            for (var i = 0; i < 20; i++) {
              await counted.commit('files', info('k$i'));
            }
            counting.reset();

            await Future.wait([
              for (var i = 0; i < 20; i++)
                counted.noteUse('files', 'k$i', at(10)),
            ]);

            for (var i = 0; i < 20; i++) {
              final got = (await counted.get('files', 'k$i'))!;
              expect(got.metadata['cellar.accessCount'], '1', reason: 'k$i');
              expect(
                got.metadata['cellar.accessedAt'],
                '${at(10).microsecondsSinceEpoch}',
              );
            }
            // The first goes at once, the nineteen that arrived meanwhile after it.
            expect(counting.writes, lessThanOrEqualTo(2));
          } finally {
            await counted.close();
          }
        },
      );

      test(
        'a key noted twice in one group is counted twice, one after the other',
        () async {
          final windowless = await IdbFileMetadataStore.open(
            factory,
            'windowless.db',
            useWindow: Duration.zero,
          );
          try {
            await windowless.commit('files', info('a'));
            await windowless.commit('files', info('b'));
            await Future.wait([
              windowless.noteUse('files', 'a', at(5)),
              windowless.noteUse('files', 'b', at(10)),
              windowless.noteUse('files', 'b', at(20)),
            ]);
            final got = (await windowless.get('files', 'b'))!;
            expect(got.metadata['cellar.accessCount'], '2');
            expect(
              got.metadata['cellar.accessedAt'],
              '${at(20).microsecondsSinceEpoch}',
            );
          } finally {
            await windowless.close();
          }
        },
      );

      test(
        'a key with no record in a group does not stop the others being noted',
        () async {
          await store.commit('files', info('a'));
          await store.commit('files', info('c'));
          await Future.wait([
            store.noteUse('files', 'a', at(10)),
            store.noteUse('files', 'gone', at(10)),
            store.noteUse('files', 'c', at(10)),
          ]);
          expect(
            (await store.get('files', 'a'))!.metadata['cellar.accessCount'],
            '1',
          );
          expect(
            (await store.get('files', 'c'))!.metadata['cellar.accessCount'],
            '1',
          );
          expect(errors, isEmpty);
        },
      );

      test('a use of a key with no record is ignored', () async {
        await store.noteUse('files', 'nope', at(1));
        expect(await store.get('files', 'nope'), isNull);
        expect(await store.count('files'), 0);
        expect(errors, isEmpty);
      });

      test(
        'a use that cannot be written is reported and does not throw',
        () async {
          await store.commit('files', info('k'));
          await store.close();
          await store.noteUse('files', 'k', at(1));
          expect(errors, hasLength(1));
          // Reopen so that tearDown has something to close.
          store = await IdbFileMetadataStore.open(factory, 'meta.db');
        },
      );

      test('a rewrite starts the use again', () async {
        await store.commit('files', info('k', written: 1));
        await store.noteUse('files', 'k', at(10));
        await store.commit('files', info('k', written: 20));
        final got = (await store.get('files', 'k'))!;
        expect(got.metadata.containsKey('cellar.accessCount'), isFalse);
      });
    });

    group('repair', () {
      DataEntry file(String key, int size, int modified) =>
          DataEntry(key: key, size: size, modified: at(modified));

      // The records of these tests stand for a database whose files may have changed
      // from outside: the partition is marked, and then its files are listed, which is
      // the order a repair must have (see markRepairNeeded).
      Future<RepairReport> repairNow(
        String partition,
        Iterable<DataEntry> listing,
      ) async {
        await store.markRepairNeeded(partition);
        return store.repair(partition, Stream.fromIterable(listing));
      }

      test(
        'adds a record for a file that has none, and drops one whose file is gone',
        () async {
          await store.commit('files', info('kept', size: 5, written: 1));
          await store.commit('files', info('gone', size: 9, written: 2));
          final report = await repairNow('files', [
            file('kept', 5, 1),
            file('new', 7, 3),
          ]);
          expect(report, const RepairReport(kept: 1, added: 1, dropped: 1));
          expect(await store.get('files', 'gone'), isNull);
          final added = (await store.get('files', 'new'))!;
          expect(added.size, 7);
          expect(added.lastModified, at(3));
          expect(added.contentType, isNull);
          expect(added.metadata, isEmpty);
        },
      );

      test('the totals follow what it adds and drops', () async {
        await store.commit('files', info('kept', size: 5));
        await store.commit('files', info('gone', size: 9));
        await repairNow('files', [file('kept', 5, 0), file('new', 7, 0)]);
        expect(await store.totalBytes(partition: 'files'), 12);
        expect(await store.count('files'), 2);
      });

      test(
        'a record whose size differs from its file takes the file\'s',
        () async {
          await store.commit(
            'files',
            info('k', size: 5, written: 1, contentType: 'a/b'),
          );
          final report = await repairNow('files', [file('k', 8, 6)]);
          expect(report.kept, 1);
          final got = (await store.get('files', 'k'))!;
          expect(got.size, 8);
          expect(got.lastModified, at(6));
          expect(got.contentType, 'a/b');
          expect(await store.totalBytes(partition: 'files'), 8);
        },
      );

      test('another partition is left alone', () async {
        await store.commit('other', info('o', size: 3));
        await repairNow('files', [file('f', 1, 0)]);
        expect(await store.get('other', 'o'), isNotNull);
        expect(await store.totalBytes(partition: 'other'), 3);
        expect((await store.repairState('other')).done, isFalse);
      });

      test(
        'a record committed after the repair was marked is left alone, though its file is not listed',
        () async {
          // A write in progress: its record is committed, and its file was not there
          // yet when the files were listed.
          await store.markRepairNeeded('files');
          await store.commit('files', info('during', size: 5));
          final report = await store.repair(
            'files',
            Stream.fromIterable(const []),
          );
          expect(report, const RepairReport(kept: 1));
          expect(await store.get('files', 'during'), isNotNull);
          expect(await store.totalBytes(partition: 'files'), 5);
        },
      );

      test(
        'what was changed before the repair was marked is judged by the listing, however recent',
        () async {
          // No clock decides: a record committed a moment before the mark had its file
          // in place before the listing, unless something outside removed it.
          await store.commit('files', info('old', size: 5));
          final report = await repairNow('files', [file('orphan', 9, 0)]);
          expect(report, const RepairReport(added: 1, dropped: 1));
        },
      );

      test('a file with no record is given one however new it is', () async {
        // New bytes are staged, never put at a key, before their record exists. So
        // a file at a key with no record, and nothing owed for it, lost its record,
        // and leaving it for "the next pass" would leave it for ever.
        final report = await repairNow('files', [file('new', 9, 3599)]);
        expect(report, const RepairReport(added: 1));
        expect(await store.get('files', 'new'), isNotNull);
      });

      test(
        'a record committed while a long listing ran is not dropped for the file the listing missed',
        () async {
          await store.markRepairNeeded('files');
          Stream<DataEntry> slowListing() async* {
            await store.commit('files', info('during', size: 5));
          }

          final report = await store.repair('files', slowListing());
          expect(report, const RepairReport(kept: 1));
          expect(await store.get('files', 'during'), isNotNull);
          expect(await store.totalBytes(partition: 'files'), 5);
        },
      );

      test(
        'a file moved in while the repair is pending, which keeps the old time it had, is left alone',
        () async {
          await store.markRepairNeeded('files');
          // Its bytes were last written a month ago; its record is a moment old.
          await store.commit(
            'files',
            info('moved', size: 5, written: -30 * 24 * 3600),
          );
          final report = await store.repair(
            'files',
            Stream.fromIterable(const []),
          );
          expect(report, const RepairReport(kept: 1));
          expect(await store.get('files', 'moved'), isNotNull);
        },
      );

      group('what the cache changes while a repair walks', () {
        // A listing is taken once, before the walk, and the walk takes minutes on a
        // large partition: the cache goes on writing and deleting meanwhile, and the
        // journal settles and clears its notes in about a second. These are the
        // changes whose files the listing shows as they were before.

        test(
          'a key written and deleted ahead of the walk is not given a record for the file that is gone',
          () async {
            // A database that was lost: the listing shows an orphan at "b". Before the
            // walk gets there the application writes "b" and deletes it, and both
            // notes are cleared: the file is gone, and nothing is owed.
            Stream<DataEntry> listing() async* {
              yield file('a', 1, 0);
              final wrote = await store.commitStaged(
                'files',
                info('b', size: 4),
                staged: '1-b',
              );
              final deleted = await store.removeLogged('files', 'b');
              await store.clearOperations([wrote, deleted]);
              yield file('b', 9, 0);
            }

            final report = await store.repair('files', listing(), pageSize: 1);
            expect(report, const RepairReport(added: 1));
            expect(await store.get('files', 'b'), isNull);
            expect(await store.check(), isEmpty);
          },
        );

        test(
          'records evicted ahead of the walk, after its listing, stay evicted',
          () async {
            // More records than one page of the walk's reading, so that the page with
            // the evicted keys is read after they were evicted: their files are in
            // the listing, their records are not.
            String key(int i) => 'k${i.toString().padLeft(5, '0')}';
            const n = 1100;
            for (var i = 0; i < n; i++) {
              await store.commit('files', info(key(i), size: 3));
            }
            await store.markRepairNeeded('files');
            final evicted = [for (var i = 1040; i < 1060; i++) key(i)];
            Stream<DataEntry> listing() async* {
              for (var i = 0; i < n; i++) {
                if (i == 10) {
                  for (final key in evicted) {
                    final note = await store.removeLogged('files', key);
                    await store.clearOperations([note]);
                  }
                }
                yield file(key(i), 3, 0);
              }
            }

            await store.repair('files', listing());
            for (final key in evicted) {
              expect(await store.get('files', key), isNull, reason: key);
            }
            expect(await store.count('files'), n - evicted.length);
            expect(await store.check(), isEmpty);
          },
        );

        test(
          'a write whose file lands after the listing keeps its record, whatever the clock says',
          () async {
            // Committed before the mark, its bytes still staged: the listing does not
            // show the file. The file lands and the note is cleared before the walk
            // gets there; and the clock has moved on by an hour. Nothing but the note
            // made at the mark says the record is still good.
            final note = await store.commitStaged(
              'files',
              info('late', size: 5),
              staged: '1-late',
            );
            await store.markRepairNeeded('files');
            Stream<DataEntry> listing() async* {
              yield file('a', 1, 0);
              await store.clearOperations([note]);
              now = now.add(const Duration(hours: 1));
            }

            final report = await store.repair('files', listing(), pageSize: 1);
            expect(report.dropped, 0);
            expect((await store.get('files', 'late'))!.size, 5);
          },
        );

        test(
          'a sign-out that removes a prefix ahead of the walk leaves no record under it',
          () async {
            // An orphan under the prefix is in the listing, and the prefix's files are
            // deleted (records or not) before the walk gets there.
            await store.commit('files', info('user/u1/x', size: 2));
            await store.markRepairNeeded('files');
            Stream<DataEntry> listing() async* {
              yield file('a', 1, 0);
              final note = await store.removePrefixLogged('files', 'user/u1/');
              await store.clearOperations([note]);
              yield file('user/u1/orphan', 7, 0);
              yield file('user/u1/x', 2, 0);
            }

            await store.repair('files', listing(), pageSize: 1);
            expect(await store.list('files', 'user/u1/'), isEmpty);
            expect(await store.check(), isEmpty);
          },
        );

        test(
          'a delete of a key whose record is not back yet deletes its file too',
          () async {
            // A database that was lost, and a file the walk has not reached: the
            // application deletes it. With no record to remove, the note is what
            // makes the file go, and what keeps the walk from bringing it back.
            final note = await store.removeLogged('files', 'not-back');
            expect(note, isNotNull);
            expect(
              (await store.owedOperations('files')).single.key,
              'not-back',
            );
            final prefix = await store.removePrefixLogged('files', 'gone/');
            expect(prefix, isNotNull);
            await store.clearOperations([note, prefix]);
            final report = await store.repair(
              'files',
              Stream.fromIterable([
                file('gone/x', 3, 0),
                file('not-back', 5, 0),
              ]),
            );
            expect(report.added, 0);
            expect(await store.count('files'), 0);
          },
        );

        test(
          'a record dropped because its file was gone is not made again from a listing that still shows the file',
          () async {
            // Removed from outside after the listing; a read found it gone and dropped
            // its record. The listing still shows the file.
            await store.commit('files', info('k', size: 5));
            await store.markRepairNeeded('files');
            Stream<DataEntry> listing() async* {
              yield file('a', 1, 0);
              await store.remove('files', 'k');
              yield file('k', 5, 0);
            }

            await store.repair('files', listing(), pageSize: 1);
            expect(await store.get('files', 'k'), isNull);
          },
        );

        test(
          'once the repair is done, nothing is noted any more and what was is let go',
          () async {
            await store.commit('files', info('a', size: 1));
            await store.repair('files', Stream.fromIterable([file('a', 1, 0)]));
            expect((await store.repairState('files')).done, isTrue);
            await store.commit('files', info('b', size: 1));
            final txn = store.database.transaction(
              IdbFileMetadataStore.changedStore,
              idbModeReadOnly,
            );
            expect(
              await txn.objectStore(IdbFileMetadataStore.changedStore).count(),
              0,
            );
            await txn.completed;
          },
        );
      });

      test('an empty partition and an empty listing', () async {
        expect(await repairNow('files', const []), const RepairReport());
        expect(await store.totalBytes(partition: 'files'), 0);
        expect((await store.repairState('files')).done, isTrue);
      });

      test(
        'a listing that is not in the order of the keys is refused',
        () async {
          await expectLater(
            repairNow('files', [file('b', 1, 0), file('a', 1, 0)]),
            throwsArgumentError,
          );
        },
      );

      test('a key the journal owes an operation for is left alone', () async {
        // A delete whose file is still to go: the record is gone, the file is listed.
        now = at(0);
        await store.commit('files', info('deleting', size: 5));
        await store.removeLogged('files', 'deleting');
        // And a write whose bytes are not in place yet: the record is there, the
        // file at the key is the old one, of another size.
        await store.commit('files', info('writing', size: 5));
        await store.commitStaged(
          'files',
          info('writing', size: 9),
          staged: '1-a',
        );
        final report = await repairNow('files', [
          file('deleting', 5, 0),
          file('writing', 5, 0),
        ]);
        expect(report, const RepairReport(kept: 1));
        expect(await store.get('files', 'deleting'), isNull);
        expect((await store.get('files', 'writing'))!.size, 9);
      });

      test('a total that is wrong is put right when the repair ends', () async {
        for (var i = 0; i < 5; i++) {
          await store.commit('files', info('k$i', size: 10));
        }
        final txn = store.database.transaction(
          IdbFileMetadataStore.totalsStore,
          idbModeReadWrite,
        );
        await txn.objectStore(IdbFileMetadataStore.totalsStore).put({
          'partition': 'files',
          'bytes': 1,
          'count': 99,
        });
        await txn.completed;
        expect(await store.check(), isNotEmpty);
        await repairNow('files', [
          for (var i = 0; i < 5; i++) file('k$i', 10, 0),
        ]);
        expect(await store.totalBytes(partition: 'files'), 50);
        expect(await store.count('files'), 5);
        expect(await store.check(), isEmpty);
      });
    });

    group('the journal of file operations', () {
      // A database in use: its partition was repaired once, when it was made.
      setUp(() => store.repair('files', Stream.fromIterable(const [])));

      test(
        'commitStaged writes the record, the total and a note, together',
        () async {
          final note = await store.commitStaged(
            'files',
            info('k', size: 10, contentType: 'a/b', metadata: {'m': '1'}),
            staged: '1-abc',
          );
          final entry = (await store.entry('files', 'k'))!;
          expect(entry.staged, '1-abc');
          expect(entry.info.size, 10);
          expect(entry.info.contentType, 'a/b');
          expect(entry.info.metadata, {'m': '1'});
          expect(await store.totalBytes(partition: 'files'), 10);
          final owed = await store.owedOperations('files');
          expect(owed.single.id, note);
          expect(owed.single.key, 'k');
          expect(owed.single.prefix, isNull);
        },
      );

      test('an overwrite changes the staged object the record names', () async {
        await store.commitStaged('files', info('k', size: 10), staged: '1-a');
        await store.commitStaged('files', info('k', size: 30), staged: '2-b');
        expect((await store.entry('files', 'k'))!.staged, '2-b');
        expect(await store.totalBytes(partition: 'files'), 30);
        expect(await store.count('files'), 1);
        expect(await store.owedOperations('files'), hasLength(2));
      });

      test('a record made without staged bytes names none', () async {
        await store.commit('files', info('k'));
        expect((await store.entry('files', 'k'))!.staged, isNull);
        expect(await store.entry('files', 'nope'), isNull);
        expect(await store.owedOperations('files'), isEmpty);
      });

      test(
        'removeLogged removes the record and notes the key; with none, notes it all the same',
        () async {
          await store.commitStaged('files', info('k', size: 10), staged: '1-a');
          await store.clearOperations([
            for (final op in await store.owedOperations('files')) op.id,
          ]);
          final note = await store.removeLogged('files', 'k');
          expect(note, isNotNull);
          expect(await store.get('files', 'k'), isNull);
          expect(await store.totalBytes(partition: 'files'), 0);
          expect((await store.owedOperations('files')).single.key, 'k');
          // A file may be at the key with no record (put there from outside): after a
          // delete, nothing is.
          expect(await store.removeLogged('files', 'k'), isNotNull);
          expect(await store.owedOperations('files'), hasLength(2));
        },
      );

      test(
        'removePrefixLogged removes what matches and notes the prefix',
        () async {
          await store.commit('files', info('a/1', size: 1));
          await store.commit('files', info('a/2', size: 2));
          await store.commit('files', info('b/1', size: 4));
          final note = await store.removePrefixLogged('files', 'a/');
          expect(note, isNotNull);
          expect((await store.list('files', '')).map((i) => i.key), ['b/1']);
          expect(await store.totalBytes(partition: 'files'), 4);
          final owed = (await store.owedOperations('files')).single;
          expect(owed.prefix, 'a/');
          expect(owed.key, isNull);
          expect(await store.removePrefixLogged('files', 'zzz'), isNotNull);
        },
      );

      test(
        'notes are oldest first, of one partition, and can be asked for by age',
        () async {
          now = at(0);
          final first = await store.commitStaged(
            'files',
            info('a'),
            staged: '1-a',
          );
          now = at(100);
          final second = await store.commitStaged(
            'files',
            info('b'),
            staged: '2-b',
          );
          await store.commitStaged('other', info('c'), staged: '3-c');
          expect((await store.owedOperations('files')).map((o) => o.id), [
            first,
            second,
          ]);
          expect(
            (await store.owedOperations(
              'files',
              before: at(50),
            )).map((o) => o.id),
            [first],
          );
          expect(await store.owedOperations('other'), hasLength(1));
          expect(await store.owedOperations('none'), isEmpty);
        },
      );

      test(
        'clearOperations clears the notes it is given and no others',
        () async {
          final a = await store.commitStaged('files', info('a'), staged: '1-a');
          final b = await store.commitStaged('files', info('b'), staged: '2-b');
          await store.clearOperations([a]);
          expect((await store.owedOperations('files')).single.id, b);
          await store.clearOperations([a, b, 999]);
          await store.clearOperations([]);
          expect(await store.owedOperations('files'), isEmpty);
        },
      );

      test(
        'isOwed is true for a noted key and for a key under a noted prefix',
        () async {
          await store.commitStaged('files', info('k'), staged: '1-a');
          await store.commit('files', info('p/1'));
          await store.removePrefixLogged('files', 'p/');
          expect(await store.isOwed('files', 'k'), isTrue);
          expect(await store.isOwed('files', 'p/9'), isTrue);
          expect(await store.isOwed('files', 'q'), isFalse);
          expect(await store.isOwed('other', 'k'), isFalse);
        },
      );

      test(
        'stagedUnder says which staged object each record under a prefix names',
        () async {
          await store.commitStaged('files', info('a/1'), staged: '1-a');
          await store.commit('files', info('a/2'));
          await store.commitStaged('files', info('b/1'), staged: '2-b');
          expect(await store.stagedUnder('files', 'a/'), {
            'a/1': '1-a',
            'a/2': null,
          });
          expect(await store.stagedUnder('files', 'zzz'), isEmpty);
        },
      );

      test(
        'replaceMetadata replaces the content type and metadata, and nothing else',
        () async {
          await store.commitStaged(
            'files',
            info(
              'k',
              size: 10,
              written: 5,
              contentType: 'a/b',
              metadata: {'a': '1'},
            ),
            staged: '1-a',
          );
          await store.noteUse('files', 'k', at(100));
          await store.replaceMetadata('files', 'k', metadata: {'b': '2'});
          final entry = (await store.entry('files', 'k'))!;
          expect(entry.staged, '1-a');
          expect(entry.info.size, 10);
          expect(entry.info.lastModified, at(5));
          expect(entry.info.contentType, isNull);
          expect(entry.info.metadata['b'], '2');
          expect(entry.info.metadata.containsKey('a'), isFalse);
          expect(entry.info.metadata['cellar.accessCount'], '1');
          await expectLater(
            store.replaceMetadata('files', 'nope'),
            throwsA(isA<FileNotFoundError>()),
          );
        },
      );

      test(
        'a use and a patch keep the staged object the record names',
        () async {
          await store.commitStaged(
            'files',
            info('k', written: 1),
            staged: '1-a',
          );
          await store.noteUse('files', 'k', at(100));
          await store.patch('files', 'k', {'x': 'y'});
          expect((await store.entry('files', 'k'))!.staged, '1-a');
        },
      );
    });

    group('the checksum and group commit', () {
      test(
        'a record keeps the checksum it was committed with, through a change of its metadata',
        () async {
          await store.commitStaged(
            'files',
            info('k', size: 3),
            staged: 's1',
            checksum: 0x12345678,
          );
          expect((await store.entry('files', 'k'))!.checksum, 0x12345678);
          await store.replaceMetadata('files', 'k', metadata: {'a': 'b'});
          expect((await store.entry('files', 'k'))!.checksum, 0x12345678);
          await store.commitStaged('files', info('n', size: 3), staged: 's2');
          expect((await store.entry('files', 'n'))!.checksum, isNull);
        },
      );

      test(
        'a repair that finds a file of another size than its summed bytes drops the record, with a note, and says so',
        () async {
          // Edge case E38.
          await store.repair('files', Stream.fromIterable(const []));
          await store.commitStaged(
            'files',
            info('k', size: 3),
            staged: 's1',
            checksum: 7,
          );
          await store.commitStaged('files', info('n', size: 3), staged: 's2');
          await store.clearOperations([
            for (final o in await store.owedOperations('files')) o.id,
          ]);
          await store.markRepairNeeded('files');
          final damaged = <(String, int)>[];
          final report = await store.repairFrom(
            'files',
            (_) => Stream.fromIterable([
              DataEntry(key: 'k', size: 5, modified: at(9)),
              DataEntry(key: 'n', size: 5, modified: at(9)),
            ]),
            onDamaged: (key, note) => damaged.add((key, note)),
          );
          expect(report.dropped, 1);
          expect(await store.entry('files', 'k'), isNull);
          expect([for (final (key, _) in damaged) key], ['k']);
          final owed = await store.owedOperations('files');
          expect([for (final o in owed) (o.key, o.id)], [damaged.single]);
          // One never summed takes the file's size, as before there was a checksum.
          expect((await store.get('files', 'n'))!.size, 5);
          expect(await store.totalBytes(partition: 'files'), 5);
        },
      );

      test(
        'a record a repair makes takes its checksum from the snapshot, for the same write only',
        () async {
          SnapshotRecord taken(String key, int size, int written, int sum) =>
              SnapshotRecord(
                partition: 'files',
                key: key,
                size: size,
                lastModified: at(written).microsecondsSinceEpoch,
                checksum: sum,
              );
          store.snapshotSource = () async => _Snapshot({
            'a': taken('a', 3, 0, 41),
            'b': taken('b', 3, 0, 42),
            // A later write of the same length: another object.
            'c': taken('c', 3, 0, 43),
          });
          await store.repair(
            'files',
            Stream.fromIterable([
              DataEntry(key: 'a', size: 3, modified: at(0)),
              DataEntry(key: 'b', size: 4, modified: at(0)),
              DataEntry(key: 'c', size: 3, modified: at(60)),
            ]),
          );
          expect((await store.entry('files', 'a'))!.checksum, 41);
          expect((await store.entry('files', 'b'))!.checksum, isNull);
          expect((await store.entry('files', 'c'))!.checksum, isNull);
        },
      );

      test(
        'writes and removals that arrive together each get their own note, and two of one key come out as one after the other',
        () async {
          await store.commitStaged('files', info('c', size: 7), staged: 's0');
          final notes = await Future.wait([
            store.commitStaged('files', info('a', size: 3), staged: 's1'),
            store.commitStaged('files', info('b', size: 4), staged: 's2'),
            store.commitStaged('files', info('a', size: 5), staged: 's3'),
            store.removeLogged('files', 'c'),
            store.removeLogged('files', 'missing'),
          ]);
          expect(notes.toSet(), hasLength(5));
          expect((await store.entry('files', 'a'))!.staged, 's3');
          expect((await store.get('files', 'a'))!.size, 5);
          expect(await store.get('files', 'c'), isNull);
          expect(await store.totalBytes(partition: 'files'), 9);
          expect(await store.count('files'), 2);
          final owed = await store.owedOperations('files');
          expect(
            [for (final o in owed) o.key],
            ['c', 'a', 'b', 'a', 'c', 'missing'],
          );
        },
      );

      test('reads that arrive together each get their own record', () async {
        for (var i = 0; i < 5; i++) {
          await store.commit('files', info('k$i', size: i + 1));
        }
        final found = await Future.wait([
          for (var i = 0; i < 6; i++) store.entry('files', 'k$i'),
        ]);
        expect([for (final e in found) e?.info.size], [1, 2, 3, 4, 5, null]);
      });
    });

    group('repair, in pages, that takes up where it stopped', () {
      String key(int i) => 'k${i.toString().padLeft(5, '0')}';
      List<DataEntry> files(int n) => [
        for (var i = 0; i < n; i++)
          DataEntry(key: key(i), size: 3, modified: at(0)),
      ];

      test(
        'a partition that was never repaired in this database is pending from the start',
        () async {
          final state = await store.repairState('files');
          expect(state.done, isFalse);
          expect(state.cursor, isNull);
          expect(state.soFar, const RepairReport());
        },
      );

      test(
        'more files than a page are all given records, and the totals follow',
        () async {
          final report = await store.repair(
            'files',
            Stream.fromIterable(files(1037)),
          );
          expect(report, const RepairReport(added: 1037));
          expect(await store.count('files'), 1037);
          expect(await store.totalBytes(partition: 'files'), 1037 * 3);
          expect(await store.check(), isEmpty);
          final state = await store.repairState('files');
          expect(state.done, isTrue);
          expect(state.cursor, isNull);
        },
      );

      test(
        'more records than a page whose files are gone are all dropped',
        () async {
          await store.repair('files', Stream.fromIterable(files(1037)));
          await store.markRepairNeeded('files');
          final report = await store.repair(
            'files',
            Stream.fromIterable(files(2)),
          );
          expect(report, const RepairReport(kept: 2, dropped: 1035));
          expect(await store.count('files'), 2);
          expect(await store.totalBytes(partition: 'files'), 6);
        },
      );

      test('the store answers while a repair runs', () async {
        const n = 2000;
        now = at(3600);
        final seen = <int>{};
        final repair = store.repair('files', Stream.fromIterable(files(n)));
        var done = false;
        unawaited(repair.whenComplete(() => done = true));
        while (!done) {
          seen.add(await store.count('files'));
        }
        await repair;
        // Not all at once: a reader between two pages finds some of the records.
        expect(
          seen.where((count) => count > 0 && count < n),
          isNotEmpty,
          reason: 'saw only $seen',
        );
        expect(await store.count('files'), n);
      });

      test(
        'a repair that is stopped has written down how far it got, and the next one goes on from there',
        () async {
          now = at(3600);
          var pages = 0;
          final first = await store.repair(
            'files',
            Stream.fromIterable(files(1200)),
            pageSize: 100,
            stop: () => ++pages == 3,
          );
          expect(first, const RepairReport(added: 300));
          var state = await store.repairState('files');
          expect(state.done, isFalse);
          expect(state.cursor, key(299));
          expect(await store.count('files'), 300);

          // What it already dealt with is not looked at again: a record removed behind
          // it stays removed, where a repair from the start would make it again.
          await store.remove('files', key(5));
          final second = await store.repair(
            'files',
            Stream.fromIterable(files(1200)),
            pageSize: 100,
          );
          expect(second, const RepairReport(added: 1200));
          expect(await store.get('files', key(5)), isNull);
          expect(await store.count('files'), 1199);
          state = await store.repairState('files');
          expect(state.done, isTrue);
          expect(state.soFar, const RepairReport(added: 1200));
        },
      );

      test('progress is told after each page', () async {
        now = at(3600);
        final told = <int>[];
        await store.repair(
          'files',
          Stream.fromIterable(files(250)),
          pageSize: 100,
          onProgress: (state) => told.add(state.soFar.added),
        );
        expect(told, [100, 200, 250]);
      });

      test('a second call while one runs is given the one that runs', () async {
        now = at(3600);
        final first = store.repair('files', Stream.fromIterable(files(600)));
        final second = store.repair('files', Stream.fromIterable(files(600)));
        expect(await second, await first);
        expect(await store.count('files'), 600);
      });

      test(
        'a partition said to need a repair is pending again, from the start',
        () async {
          now = at(3600);
          await store.repair('files', Stream.fromIterable(files(10)));
          expect((await store.repairState('files')).done, isTrue);
          await store.markRepairNeeded('files');
          final state = await store.repairState('files');
          expect(state.done, isFalse);
          expect(state.cursor, isNull);
          expect(state.soFar, const RepairReport());
        },
      );

      test('a partition that is in sync is left as it is', () async {
        await store.repair('files', Stream.fromIterable(files(3)));
        final again = await store.repair(
          'files',
          Stream.fromIterable(const []),
        );
        expect(again, const RepairReport(added: 3), reason: 'the last one');
        expect(await store.count('files'), 3, reason: 'nothing dropped');
      });

      group('two runners at once', () {
        late IdbFileMetadataStore other;

        setUp(() async {
          // A second connection to the same database: another tab, or process,
          // whose lock failed (the lock is what keeps it to one; nothing depends on it).
          other = await IdbFileMetadataStore.open(factory, 'meta.db');
        });

        tearDown(() => other.close());

        /// A listing that stops after its second file until [release] completes: the
        /// walk has written its first page by then.
        Stream<DataEntry> held(Completer<void> release, int n) async* {
          for (var i = 0; i < n; i++) {
            yield DataEntry(key: key(i), size: 3, modified: at(0));
            if (i == 1) await release.future;
          }
        }

        test(
          'leave the partition right, and the slower stops once the other is done',
          () async {
            final release = Completer<void>();
            final slow = store.repair('files', held(release, 300), pageSize: 1);
            while ((await other.repairState('files')).cursor == null) {
              await Future<void>.delayed(const Duration(milliseconds: 5));
            }
            final fast = await other.repair(
              'files',
              Stream.fromIterable(files(300)),
            );
            expect(fast.added, greaterThan(0));
            expect((await other.repairState('files')).done, isTrue);
            // The slow one wakes, finds the repair finished, and writes nothing more.
            release.complete();
            await slow;
            final state = await store.repairState('files');
            expect(state.done, isTrue);
            expect(await store.count('files'), 300);
            expect(await store.check(), isEmpty);
          },
        );
      });

      test(
        'repairFrom asks for the listing once, from where the repair stopped',
        () async {
          await store.repair(
            'files',
            Stream.fromIterable(files(1200)),
            pageSize: 100,
            stop: () => true,
          );
          final stoppedAt = (await store.repairState('files')).cursor;
          expect(stoppedAt, isNotNull);
          final asked = <String?>[];
          await store.repairFrom('files', (after) {
            asked.add(after);
            return Stream.fromIterable(
              files(
                1200,
              ).where((f) => after == null || f.key.compareTo(after) > 0),
            );
          });
          expect(asked, [stoppedAt]);
          expect(await store.count('files'), 1200);
          expect((await store.repairState('files')).done, isTrue);
        },
      );

      test(
        'repairFrom asks for no listing when the partition is in sync',
        () async {
          await store.repair('files', Stream.fromIterable(files(3)));
          var asked = false;
          await store.repairFrom('files', (_) {
            asked = true;
            return const Stream.empty();
          });
          expect(asked, isFalse);
        },
      );

      group('a sweep', () {
        test(
          'is begun only on a partition in sync, and is marked a sweep',
          () async {
            expect(await store.startSweep('files'), isFalse, reason: 'new');
            await store.repair('files', Stream.fromIterable(files(3)));
            expect(await store.startSweep('files'), isTrue);
            final state = await store.repairState('files');
            expect(state.done, isFalse);
            expect(state.sweep, isTrue);
            expect(await store.startSweep('files'), isFalse, reason: 'pending');
          },
        );

        test(
          'finds what changed from outside, and says when it finished',
          () async {
            await store.repair('files', Stream.fromIterable(files(5)));
            await store.startSweep('files');
            now = at(600);
            // k00002 removed from outside, k00009 added.
            final report = await store.repair(
              'files',
              Stream.fromIterable([
                for (final f in files(5))
                  if (f.key != key(2)) f,
                DataEntry(key: key(9), size: 3, modified: at(0)),
              ]),
            );
            expect(report.dropped, 1);
            expect(report.added, 1);
            final state = await store.repairState('files');
            expect(state.done, isTrue);
            expect(state.sweep, isTrue);
            expect(state.doneAt, at(600));
          },
        );

        test(
          'is not a repair after a loss: anyRecoveryUnfinished counts only those',
          () async {
            expect(
              await store.anyRecoveryUnfinished(),
              isFalse,
              reason: 'no row',
            );
            await store.markRepairNeeded('files');
            expect(await store.anyRecoveryUnfinished(), isTrue);
            await store.repair('files', Stream.fromIterable(const []));
            await store.startSweep('files');
            expect(await store.anyRecoveryUnfinished(), isFalse);
          },
        );

        test(
          'a write and a delete committed before a sweep began, whose files change after its listing, are left to the journal',
          () async {
            // Edge case E12, from the other side: a write and a delete committed before
            // the sweep began have no change note of their own. The mark notes every
            // key owed as changed, so the write's file landing after the listing, the
            // delete's file going after it, and both notes cleared before the page is
            // committed, leave the journal's records as they are.
            await store.repair(
              'files',
              Stream.fromIterable([
                DataEntry(key: 'd', size: 3, modified: at(0)),
              ]),
            );
            final written = await store.commitStaged(
              'files',
              info('w', size: 3),
              staged: 's-w',
            );
            final deleted = await store.removeLogged('files', 'd');
            expect(await store.startSweep('files'), isTrue);
            Stream<DataEntry> listing() async* {
              // Taken before either file changed: d is there, w is not yet.
              yield DataEntry(key: 'd', size: 3, modified: at(0));
              await store.clearOperations([written, deleted]);
            }

            final report = await store.repair('files', listing());
            expect(report.dropped, 0);
            expect(report.added, 0);
            expect((await store.get('files', 'w'))?.size, 3);
            expect(await store.get('files', 'd'), isNull);
          },
        );

        test('a mark during a sweep makes it a repair after a loss', () async {
          await store.repair('files', Stream.fromIterable(const []));
          await store.startSweep('files');
          await store.markRepairNeeded('files');
          expect((await store.repairState('files')).sweep, isFalse);
        });
      });

      test(
        'marked needed again while it runs, a repair stops at its next page and begins again from the start',
        () async {
          final marked = Completer<void>();
          Stream<DataEntry> listing() async* {
            for (var i = 0; i < 300; i++) {
              if (i == 100) {
                await store.markRepairNeeded('files');
                marked.complete();
              }
              yield DataEntry(key: key(i), size: 3, modified: at(0));
            }
          }

          await store.repair('files', listing(), pageSize: 10);
          await marked.future;
          final state = await store.repairState('files');
          expect(state.done, isFalse);
          expect(state.cursor, isNull, reason: 'from the start');
          expect(state.soFar, const RepairReport());
          final again = await store.repair(
            'files',
            Stream.fromIterable(files(300)),
          );
          expect(again.added + again.kept, 300);
          expect((await store.repairState('files')).done, isTrue);
        },
      );

      test('adopt makes the record of one file, once', () async {
        final file = DataEntry(key: 'k', size: 9, modified: at(5));
        expect(await store.adopt('files', file), isTrue);
        final got = (await store.get('files', 'k'))!;
        expect(got.size, 9);
        expect(got.lastModified, at(5));
        expect(await store.totalBytes(partition: 'files'), 9);
        expect(await store.adopt('files', file), isFalse);
        expect(await store.count('files'), 1);
      });

      test('adopt leaves a key the journal owes an operation for', () async {
        await store.commit('files', info('k', size: 5));
        await store.removeLogged('files', 'k');
        expect(
          await store.adopt(
            'files',
            DataEntry(key: 'k', size: 5, modified: at(0)),
          ),
          isFalse,
        );
        expect(await store.get('files', 'k'), isNull);
      });

      test(
        'adopt leaves a key the cache changed while the repair was pending',
        () async {
          // Written and deleted, and both notes cleared: the file a lookup saw a
          // moment ago may be the one the delete removed.
          final wrote = await store.commitStaged(
            'files',
            info('k', size: 5),
            staged: '1-k',
          );
          final deleted = await store.removeLogged('files', 'k');
          await store.clearOperations([wrote, deleted]);
          expect(
            await store.adopt(
              'files',
              DataEntry(key: 'k', size: 5, modified: at(0)),
            ),
            isFalse,
          );
          expect(await store.get('files', 'k'), isNull);
        },
      );

      test('adopt does nothing once the repair is done', () async {
        await store.repair('files', Stream.fromIterable(const []));
        expect(
          await store.adopt(
            'files',
            DataEntry(key: 'k', size: 5, modified: at(0)),
          ),
          isFalse,
        );
      });

      test(
        'recountTotals sets a total that is wrong to what the records add up to',
        () async {
          for (var i = 0; i < 5; i++) {
            await store.commit('files', info('k$i', size: 10));
          }
          final txn = store.database.transaction(
            IdbFileMetadataStore.totalsStore,
            idbModeReadWrite,
          );
          await txn.objectStore(IdbFileMetadataStore.totalsStore).put({
            'partition': 'files',
            'bytes': 1,
            'count': 99,
          });
          await txn.completed;
          await store.recountTotals('files');
          expect(await store.totalBytes(partition: 'files'), 50);
          expect(await store.count('files'), 5);
          expect(await store.check(), isEmpty);
        },
      );
    });

    group('withMd5', () {
      ObjectInfo withDigest(String key, String? md5, {int written = 0}) => info(
        key,
        written: written,
        metadata: {md5MetadataKey: ?md5, 'other': 'x'},
      );

      Future<List<String>> keysWith(String partition, String md5) async => [
        for (final found in await store.withMd5(partition, md5)) found.key,
      ];

      test(
        'finds the records of a partition that hold a digest, by key',
        () async {
          await store.commit('files', withDigest('d', 'AAA'));
          await store.commit('files', withDigest('a', 'AAA'));
          await store.commit('files', withDigest('b', 'BBB'));
          await store.commit('files', withDigest('c', null));
          await store.commit('other', withDigest('a', 'AAA'));

          expect(await keysWith('files', 'AAA'), ['a', 'd']);
          expect(await keysWith('files', 'BBB'), ['b']);
          expect(await keysWith('files', 'ZZZ'), isEmpty);
          expect(await keysWith('other', 'AAA'), ['a']);
          expect(await keysWith('nowhere', 'AAA'), isEmpty);
          final found = (await store.withMd5('files', 'BBB')).single;
          expect(found.metadata, {md5MetadataKey: 'BBB', 'other': 'x'});
        },
      );

      test(
        'follows a commit over the key, a patch, a replacement and a removal',
        () async {
          await store.commit('files', withDigest('k', 'AAA'));

          await store.commit('files', withDigest('k', 'BBB', written: 5));
          expect(await keysWith('files', 'AAA'), isEmpty);
          expect(await keysWith('files', 'BBB'), ['k']);

          await store.patch('files', 'k', {md5MetadataKey: 'CCC'});
          expect(await keysWith('files', 'BBB'), isEmpty);
          expect(await keysWith('files', 'CCC'), ['k']);

          await store.patch('files', 'k', {'other': 'y'});
          expect(await keysWith('files', 'CCC'), ['k'], reason: 'another key');

          await store.replaceMetadata(
            'files',
            'k',
            metadata: {md5MetadataKey: 'DDD'},
          );
          expect(await keysWith('files', 'CCC'), isEmpty);
          expect(await keysWith('files', 'DDD'), ['k']);

          await store.replaceMetadata('files', 'k');
          expect(await keysWith('files', 'DDD'), isEmpty);

          await store.patch('files', 'k', {md5MetadataKey: 'EEE'});
          await store.remove('files', 'k');
          expect(await keysWith('files', 'EEE'), isEmpty);
        },
      );

      test('a use of the record does not take it out', () async {
        await store.commit('files', withDigest('k', 'AAA'));
        await store.noteUse('files', 'k', at(10));
        expect(await keysWith('files', 'AAA'), ['k']);
      });
    });

    group('upgrade', () {
      test(
        'a database made before the digest index gets it when it is opened, filled from the records it holds',
        () async {
          await store.close();
          // Version 2's layout, as it was written: no `byMd5`.
          final old = await factory.open(
            'version2.db',
            version: 2,
            onUpgradeNeeded: (event) {
              final database = event.database;
              final records = database.createObjectStore(
                IdbFileMetadataStore.recordsStore,
                keyPath: ['partition', 'key'],
              );
              records.createIndex(IdbFileMetadataStore.byModified, [
                'partition',
                'lastModified',
              ]);
              records.createIndex(IdbFileMetadataStore.byUsed, [
                'partition',
                'lastUsed',
              ]);
              records.createIndex(IdbFileMetadataStore.byCount, [
                'partition',
                'accessCount',
                'lastUsed',
              ]);
              records.createIndex(IdbFileMetadataStore.bySize, [
                'partition',
                'size',
              ]);
              database.createObjectStore(
                IdbFileMetadataStore.totalsStore,
                keyPath: 'partition',
              );
              database.createObjectStore(
                IdbFileMetadataStore.operationsStore,
                keyPath: 'id',
                autoIncrement: true,
              );
              database.createObjectStore(
                IdbFileMetadataStore.repairsStore,
                keyPath: 'partition',
              );
              database.createObjectStore(
                IdbFileMetadataStore.changedStore,
                keyPath: ['partition', 'key'],
              );
            },
          );
          final txn = old.transaction(
            IdbFileMetadataStore.recordsStore,
            idbModeReadWrite,
          );
          final records = txn.objectStore(IdbFileMetadataStore.recordsStore);
          for (final (key, metadata) in [
            ('with', {md5MetadataKey: 'AAA'}),
            ('without', <String, String>{}),
          ]) {
            await records.put({
              'partition': 'files',
              'key': key,
              'size': 3,
              'lastModified': 0,
              'lastUsed': 0,
              'accessCount': 0,
              'metadata': metadata,
            });
          }
          await txn.completed;
          old.close();

          store = await IdbFileMetadataStore.open(factory, 'version2.db');

          expect(
            [for (final f in await store.withMd5('files', 'AAA')) f.key],
            ['with'],
          );
          expect(
            await store.list('files', ''),
            hasLength(2),
            reason: 'no record was lost',
          );
        },
      );

      test(
        'a new index added in a later version keeps every record and fills itself',
        () async {
          for (var i = 0; i < 5; i++) {
            await store.commit('files', info('k$i', size: 100 + i, written: i));
          }
          await store.close();
          const next = IdbFileMetadataStore.schemaVersion + 1;
          final upgraded = await factory.open(
            'meta.db',
            version: next,
            onUpgradeNeeded: (event) {
              IdbFileMetadataStore.createSchema(event);
              event.transaction
                  .objectStore(IdbFileMetadataStore.recordsStore)
                  .createIndex('byTime', ['partition', 'lastModified', 'size']);
            },
          );
          final txn = upgraded.transaction(
            IdbFileMetadataStore.recordsStore,
            idbModeReadOnly,
          );
          final records = txn.objectStore(IdbFileMetadataStore.recordsStore);
          expect(await records.count(), 5);
          final first = await records.index('byTime').getAll(null, 2);
          expect(first, hasLength(2));
          await txn.completed;
          upgraded.close();
          // Reopen the store at the version the test's tearDown expects.
          store = IdbFileMetadataStore(
            await factory.open('meta.db', version: next),
          );
          expect(await store.get('files', 'k3'), isNotNull);
        },
      );
    });
  }
}

/// A snapshot of a few records, by key.
class _Snapshot implements SnapshotLookup {
  _Snapshot(this._records);

  final Map<String, SnapshotRecord> _records;

  @override
  SnapshotRecord? recordOf(String partition, String key) => _records[key];
}
