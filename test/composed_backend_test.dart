import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar.dart';
import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_shim/idb_shim.dart';
import 'package:test/test.dart';

import 'support/engines.dart';
import 'support/engines_io.dart';

Uint8List bytes(int n, [int seed = 0]) =>
    Uint8List.fromList(List.generate(n, (i) => (i + seed) & 0xff));

/// Counts the listings it is asked for, which the lifecycle must not need.
class CountingLists extends ForwardingBackend {
  CountingLists(super.inner);

  int lists = 0;

  @override
  Future<List<ObjectInfo>> list(String prefix) {
    lists++;
    return super.list(prefix);
  }
}

void main() {
  forEachEngine((engine) {
    late IdbFactory factory;
    late Future<void> Function() cleanUp;
    late Directory dir;
    late IdbFileMetadataStore metadata;
    late FileDataStore data;
    late ComposedBackend backend;
    var clock = DateTime.now().toUtc();

    setUp(() async {
      (factory, cleanUp) = await engine.create();
      dir = await Directory.systemTemp.createTemp('cellar_idb_data_');
      clock = DateTime.now().toUtc();
      metadata = await IdbFileMetadataStore.open(
        factory,
        'meta.db',
        now: () => clock,
        useWindow: Duration.zero,
      );
      data = FileDataStore(dir.path);
      backend = ComposedBackend(
        partition: 'files',
        data: data,
        metadata: metadata,
        now: () => clock,
      );
    });

    tearDown(() async {
      await metadata.close();
      await cleanUp();
      await dir.delete(recursive: true);
    });

    /// Waits for the use a read noted without waiting, which is a write of its own.
    Future<void> settleUses() =>
        Future<void>.delayed(const Duration(milliseconds: 50));

    group('what a write leaves', () {
      test(
        'is the bytes in the data store and one record that describes them',
        () async {
          await backend.write(
            'a/b',
            bytes(100),
            const WriteOptions(contentType: 'image/png', metadata: {'k': 'v'}),
          );
          expect(await data.read('a/b'), bytes(100));
          final info = (await backend.head('a/b'))!;
          expect(info.size, 100);
          expect(info.contentType, 'image/png');
          expect(info.metadata, {'k': 'v'});
          expect(info.lastModified, (await data.stat('a/b'))!.modified);
          expect(await metadata.totalBytes(partition: 'files'), 100);
        },
      );

      test('an overwrite changes the record and the total', () async {
        await backend.write('k', bytes(100));
        await backend.write('k', bytes(30));
        expect((await backend.head('k'))!.size, 30);
        expect(await metadata.totalBytes(partition: 'files'), 30);
        expect(await metadata.count('files'), 1);
      });

      test(
        'a stream that fails leaves the previous object and its record',
        () async {
          await backend.write('k', bytes(10));
          final failing = Stream<List<int>>.fromFutures([
            Future.value(bytes(5)),
            Future.error(StateError('boom')),
          ]);
          await expectLater(
            backend.writeStream('k', failing),
            throwsA(isA<StateError>()),
          );
          expect(await backend.read('k'), bytes(10));
          expect((await backend.head('k'))!.size, 10);
          expect(await metadata.totalBytes(partition: 'files'), 10);
        },
      );

      test('a move-import takes the file and makes the record', () async {
        final source = File(
          '${dir.path}/../cellar_idb_import_${DateTime.now().microsecondsSinceEpoch}',
        )..writeAsBytesSync(bytes(64));
        await backend.importFile(
          'imported',
          source.path,
          move: true,
          options: const WriteOptions(contentType: 'video/mp4'),
        );
        expect(source.existsSync(), isFalse);
        expect((await backend.head('imported'))!.size, 64);
        expect((await backend.head('imported'))!.contentType, 'video/mp4');
        expect(await backend.read('imported'), bytes(64));
      });
    });

    group('the record is the commit', () {
      test(
        'a file with no record is not an object until a reconcile adopts it',
        () async {
          await data.write('orphan', bytes(20));
          expect(await backend.exists('orphan'), isFalse);
          expect(await backend.list(''), isEmpty);
          expect(await metadata.totalBytes(partition: 'files'), 0);
          clock = clock.add(const Duration(hours: 1));
          await backend.reconcile('');
          expect(await backend.exists('orphan'), isTrue);
          expect(await metadata.totalBytes(partition: 'files'), 20);
        },
      );

      test('a record whose file is gone is dropped by a reconcile', () async {
        await backend.write('a', bytes(10));
        await backend.write('b', bytes(10));
        await data.delete('a');
        clock = clock.add(const Duration(hours: 1));
        await backend.reconcile('');
        expect(await backend.exists('a'), isFalse);
        expect(await backend.exists('b'), isTrue);
        expect(await metadata.totalBytes(partition: 'files'), 10);
      });

      test(
        'a delete takes the record first, so a crash after it leaves an orphan, not a record without a file',
        () async {
          await backend.write('k', bytes(10));
          await backend.delete('k');
          expect(await backend.exists('k'), isFalse);
          expect(await data.exists('k'), isFalse);
          expect(await metadata.totalBytes(partition: 'files'), 0);
        },
      );

      test('deletePrefix removes both halves of what matches', () async {
        await backend.write('a/1', bytes(1));
        await backend.write('a/2', bytes(2));
        await backend.write('b/1', bytes(4));
        await backend.deletePrefix('a/');
        expect((await backend.list('')).map((i) => i.key), ['b/1']);
        expect(await data.list(''), hasLength(1));
        expect(await metadata.totalBytes(partition: 'files'), 4);
      });
    });

    group('copy and metadata', () {
      test(
        'a copy has the content type and metadata of its source, and none of its use',
        () async {
          await backend.write(
            'src',
            bytes(10),
            const WriteOptions(contentType: 'a/b', metadata: {'k': 'v'}),
          );
          await backend.read('src');
          await settleUses();
          expect(
            (await backend.head(
              'src',
            ))!.metadata.containsKey('cellar.accessCount'),
            isTrue,
          );
          await backend.copy('src', 'dst');
          final copy = (await backend.head('dst'))!;
          expect(copy.contentType, 'a/b');
          expect(copy.metadata, {'k': 'v'});
          expect(await backend.read('dst'), bytes(10));
        },
      );

      test(
        'updateMetadata replaces the caller\'s metadata and keeps the use',
        () async {
          await backend.write(
            'k',
            bytes(10),
            const WriteOptions(metadata: {'a': '1'}),
          );
          await backend.read('k');
          await settleUses();
          await backend.updateMetadata(
            'k',
            contentType: 'x/y',
            metadata: {'b': '2'},
          );
          final info = (await backend.head('k'))!;
          expect(info.contentType, 'x/y');
          expect(info.metadata['b'], '2');
          expect(info.metadata.containsKey('a'), isFalse);
          expect(info.metadata['cellar.accessCount'], '1');
        },
      );

      test('patchMetadata merges', () async {
        await backend.write(
          'k',
          bytes(10),
          const WriteOptions(metadata: {'a': '1', 'b': '2'}),
        );
        await backend.patchMetadata('k', {'a': null, 'c': '3'});
        expect((await backend.head('k'))!.metadata, {'b': '2', 'c': '3'});
      });
    });

    group('a read notes a use', () {
      test('read, readStream, readRange and materialize each do', () async {
        for (final key in ['r', 's', 'g', 'm']) {
          await backend.write(key, bytes(10));
        }
        await backend.read('r');
        await backend.readStream('s').drain<void>();
        await backend.readRange('g', start: 0, length: 3);
        await (await backend.materialize('m')).release();
        await settleUses();
        for (final key in ['r', 's', 'g', 'm']) {
          expect(
            (await backend.head(key))!.metadata['cellar.accessCount'],
            '1',
            reason: key,
          );
        }
      });

      test(
        'a read of a key that is not there throws, and notes nothing',
        () async {
          await expectLater(
            backend.read('nope'),
            throwsA(isA<FileNotFoundError>()),
          );
          await settleUses();
          expect(await metadata.count('files'), 0);
        },
      );
    });

    group('UsageSource', () {
      test(
        'the partition\'s bytes are the total, and a sub-prefix is added up',
        () async {
          await backend.write('p/a/1', bytes(1));
          await backend.write('p/a/2', bytes(2));
          await backend.write('p/b/1', bytes(4));
          expect(await backend.bytesUnder(''), 7);
          expect(await backend.bytesUnder('p/a/'), 3);
          expect(await backend.bytesUnder('nothing'), 0);
        },
      );

      test(
        'with a key prefix, the whole partition is exactly that prefix',
        () async {
          final prefixed = ComposedBackend(
            partition: 'files',
            data: data,
            metadata: metadata,
            keyPrefix: 'user/u1/',
          );
          await prefixed.write('user/u1/a', bytes(5));
          await prefixed.write('user/u1/b', bytes(6));
          expect(await prefixed.bytesUnder('user/u1/'), 11);
          expect(await prefixed.bytesUnder('user/u1/a'), 5);
          final all = await prefixed.candidates(
            'user/u1/',
            order: EvictionOrder.oldestWritten,
          );
          expect(all, hasLength(2));
        },
      );

      test('candidates come in the named order, a page at a time', () async {
        for (var i = 0; i < 5; i++) {
          clock = clock.add(const Duration(seconds: 1));
          await backend.write('k$i', bytes(1));
          // Written in order; the real clock is what the data store stamps.
          await Future<void>.delayed(const Duration(milliseconds: 5));
        }
        List<String> keys(List<ObjectInfo>? l) => l!.map((i) => i.key).toList();
        expect(
          keys(
            await backend.candidates('', order: EvictionOrder.oldestWritten),
          ),
          ['k0', 'k1', 'k2', 'k3', 'k4'],
        );
        expect(
          keys(
            await backend.candidates(
              '',
              order: EvictionOrder.oldestWritten,
              limit: 2,
              skip: 1,
            ),
          ),
          ['k1', 'k2'],
        );
      });

      test(
        'a growth listener is told when the partition grows, and not when it shrinks',
        () async {
          final told = <int>[];
          final stop = backend.addGrowthListener('', told.add);
          await backend.write('a', bytes(10));
          await backend.write('b', bytes(5));
          expect(told, [10, 15]);
          await backend.write('a', bytes(2));
          await backend.delete('b');
          expect(told, [10, 15]);
          stop();
          await backend.write('c', bytes(100));
          expect(told, [10, 15]);
        },
      );

      test(
        'a listener that throws does not fail the write, and is reported',
        () async {
          final errors = <Object>[];
          final reporting = ComposedBackend(
            partition: 'files',
            data: data,
            metadata: metadata,
            onError: (error, _) => errors.add(error),
          );
          reporting.addGrowthListener('', (_) => throw StateError('listener'));
          await reporting.write('a', bytes(1));
          expect(await reporting.exists('a'), isTrue);
          expect(errors, hasLength(1));
        },
      );

      test('forget drops the record, so the object stops counting', () async {
        await backend.write('a', bytes(10));
        await backend.forget('a');
        expect(await backend.bytesUnder(''), 0);
      });
    });

    group('the lifecycle, through Cellar', () {
      Future<(Cellar, CountingLists)> open(Lifecycle lifecycle) async {
        final counting = CountingLists(backend);
        final cellar = Cellar.withBackends(
          {'files': counting},
          defaultPartition: 'files',
          lifecycles: {'files': lifecycle},
        );
        await cellar.open();
        return (cellar, counting);
      }

      test(
        'a cap kept as it is written to evicts the least recently used, and lists nothing',
        () async {
          final (cellar, counting) = await open(
            const Lifecycle.cache(
              maxBytes: 130,
              enforceOnWrite: true,
              evictionPolicy: EvictionPolicy.leastRecentlyUsed,
            ),
          );
          for (var i = 0; i < 4; i++) {
            await cellar.write('k$i', bytes(30));
            await Future<void>.delayed(const Duration(milliseconds: 5));
          }
          // Read k0 so that it is the most recently used.
          clock = clock.add(const Duration(hours: 1));
          await cellar.read('k0');
          await settleUses();
          await cellar.write('k4', bytes(30));
          await cellar.settle();
          final listedByTheLifecycle = counting.lists;
          expect(
            await metadata.totalBytes(partition: 'files'),
            lessThanOrEqualTo(130),
          );
          final left = (await cellar.list('')).map((i) => i.key).toSet();
          expect(left, contains('k0'), reason: 'k0 was read last');
          expect(left, contains('k4'));
          expect(
            left,
            isNot(contains('k1')),
            reason: 'k1 was used longest ago',
          );
          expect(
            listedByTheLifecycle,
            0,
            reason: 'a database is asked, not listed',
          );
          // What was evicted is gone from the bytes too.
          expect(await data.exists('k1'), isFalse);
          await cellar.close();
        },
      );

      test('the total a cap reads is the one the database keeps', () async {
        final (cellar, _) = await open(const Lifecycle.cache(maxBytes: 1000));
        await cellar.write('a', bytes(10));
        await cellar.write('b', bytes(20));
        expect(await cellar.totalSize(''), 30);
        await cellar.close();
      });

      test(
        'freeBytes frees what was asked, in the policy order, and never lists',
        () async {
          final (cellar, counting) = await open(
            const Lifecycle.cache(
              maxBytes: 1000,
              evictionPolicy: EvictionPolicy.oldestWritten,
            ),
          );
          for (var i = 0; i < 5; i++) {
            await cellar.write('k$i', bytes(10));
            await Future<void>.delayed(const Duration(milliseconds: 5));
          }
          final freed = await cellar.freeBytes(25);
          expect(freed, greaterThanOrEqualTo(25));
          final left = (await cellar.list('')).map((i) => i.key).toSet();
          expect(left, {'k3', 'k4'});
          expect(counting.lists, 1, reason: 'only the list this test made');
          await cellar.close();
        },
      );
    });
  }, [memoryEngine, sqliteEngine]);
}
