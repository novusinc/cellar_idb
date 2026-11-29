import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar.dart';
import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_shim/idb_shim.dart';
import 'package:test/test.dart';

import 'support/dying_metadata_store.dart';
import 'support/engines.dart';
import 'support/engines_io.dart';
import 'support/in_sync.dart';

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

/// Counts the listings of the files, which nothing but a rebuild may ask for.
class CountingData extends FileDataStore {
  CountingData(super.baseDir);

  int lists = 0;

  /// Run once, after the next listing is taken and before it is handed back.
  Future<void> Function()? afterNextList;

  /// Asked before each look at whether a file exists: an answer of its own, or null
  /// for the real one.
  Future<bool?> Function(String key)? onExists;

  @override
  Future<bool> exists(String key) async {
    final answer = await onExists?.call(key);
    return answer ?? super.exists(key);
  }

  @override
  Future<List<DataEntry>> list(String prefix) async {
    lists++;
    final listed = await super.list(prefix);
    final after = afterNextList;
    afterNextList = null;
    if (after != null) await after();
    return listed;
  }
}

void main() {
  forEachEngine((engine) {
    late IdbFactory factory;
    late Future<void> Function() cleanUp;
    late Directory dir;
    late IdbFileMetadataStore metadata;
    late CountingData data;
    late ComposedBackend backend;
    final lost = <String>[];
    var clock = DateTime.now().toUtc();

    setUp(() async {
      (factory, cleanUp) = await engine.create();
      dir = await Directory.systemTemp.createTemp('cellar_idb_data_');
      clock = DateTime.now().toUtc();
      lost.clear();
      metadata = await IdbFileMetadataStore.open(
        factory,
        'meta.db',
        now: () => clock,
        useWindow: Duration.zero,
      );
      data = CountingData(dir.path);
      backend = await ComposedBackend.open(
        partition: 'files',
        data: data,
        metadata: metadata,
        now: () => clock,
        onLost: lost.add,
      );
      // A new database: the partition's rebuild finds nothing, and is done.
      await backend.rebuilt;
      data.lists = 0;
    });

    tearDown(() async {
      await backend.dispose();
      await metadata.close();
      await cleanUp();
      await dir.delete(recursive: true);
    });

    /// Waits for the use a read noted without waiting, which is a write of its own.
    Future<void> settleUses() =>
        Future<void>.delayed(const Duration(milliseconds: 50));

    group('what a write leaves', () {
      test(
        'is the bytes at the key, one record that describes them, and nothing staged or owed',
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
          await backend.dispose();
          await expectInSync(data, metadata);
        },
      );

      test(
        'an overwrite changes the bytes, the record and the total',
        () async {
          await backend.write('k', bytes(100));
          await backend.write('k', bytes(30, 5));
          expect(await backend.read('k'), bytes(30, 5));
          expect((await backend.head('k'))!.size, 30);
          expect(await metadata.totalBytes(partition: 'files'), 30);
          expect(await metadata.count('files'), 1);
        },
      );

      test(
        'a stream that fails leaves the previous object, its record, and nothing staged',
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
          await backend.dispose();
          await expectInSync(data, metadata);
        },
      );

      test(
        'a key that is not one is refused before anything is staged',
        () async {
          await expectLater(
            backend.write('../up', bytes(1)),
            throwsA(isA<InvalidKeyError>()),
          );
          expect(await data.listStaged(), isEmpty);
          expect(await metadata.count('files'), 0);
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

      test('writing never lists the files', () async {
        for (var i = 0; i < 5; i++) {
          await backend.write('k$i', bytes(10));
        }
        await backend.write('k0', bytes(20));
        await backend.delete('k1');
        expect(data.lists, 0);
      });
    });

    group('delete', () {
      test('removes the record and the bytes', () async {
        await backend.write('k', bytes(10));
        await backend.delete('k');
        expect(await backend.exists('k'), isFalse);
        expect(await data.exists('k'), isFalse);
        await backend.delete('k');
        await backend.dispose();
        await expectInSync(data, metadata);
      });

      test(
        'deletePrefix removes both halves of what matches, and only that',
        () async {
          await backend.write('a/1', bytes(1));
          await backend.write('a/2', bytes(2));
          await backend.write('ab', bytes(4));
          await backend.write('b/1', bytes(8));
          await backend.deletePrefix('a/');
          expect((await backend.list('')).map((i) => i.key).toSet(), {
            'ab',
            'b/1',
          });
          await backend.deletePrefix('a');
          expect((await backend.list('')).map((i) => i.key), ['b/1']);
          await backend.dispose();
          await expectInSync(data, metadata);
        },
      );
    });

    group('operations at once', () {
      test(
        'a prefix delete and a write under it, in either order, end in sync',
        () async {
          for (var round = 0; round < 10; round++) {
            await backend.write('a/old', bytes(5));
            await Future.wait([
              backend.deletePrefix('a/'),
              backend.write('a/new', bytes(7, round)),
            ]);
            final present = await backend.exists('a/new');
            if (present) expect(await backend.read('a/new'), bytes(7, round));
            expect(await backend.exists('a/old'), isFalse);
            expect(await data.exists('a/new'), present);
            expect(await data.exists('a/old'), isFalse);
            await backend.deletePrefix('');
          }
        },
      );

      test(
        'writes, overwrites, deletes and copies of a few keys, all at once',
        () async {
          var version = 0;
          Uint8List content(int v) => bytes(10 + v % 50, v);
          for (var round = 0; round < 20; round++) {
            final work = <Future<void>>[];
            for (var i = 0; i < 12; i++) {
              final key = 'k${(round * 7 + i * 3) % 5}';
              final v = ++version;
              switch ((round + i) % 4) {
                case 0 || 1:
                  work.add(
                    backend.write(
                      key,
                      content(v),
                      WriteOptions(metadata: {'v': '$v'}),
                    ),
                  );
                case 2:
                  work.add(backend.delete(key));
                default:
                  work.add(
                    backend
                        .copy(key, 'copy-$key')
                        .catchError(
                          (Object _) {},
                          test: (e) => e is FileNotFoundError,
                        ),
                  );
              }
            }
            await Future.wait(work);
          }
          // Whatever order they landed in, each object's bytes are those of its record.
          for (final info in await backend.list('')) {
            final v = int.parse(info.metadata['v']!);
            expect(await backend.read(info.key), content(v), reason: info.key);
          }
          await backend.dispose();
          await expectInSync(data, metadata);
        },
      );

      test(
        'a read asked for during a write sees one object whole, never a mixture',
        () async {
          await backend.write('k', bytes(10, 1));
          final write = backend.write('k', bytes(20, 2));
          final read = backend.read('k');
          await write;
          expect(await read, anyOf(equals(bytes(10, 1)), equals(bytes(20, 2))));
          expect(await backend.read('k'), bytes(20, 2));
        },
      );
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
          expect(await backend.read('k'), bytes(10));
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
          expect(lost, isEmpty);
        },
      );
    });

    group('a timed pass while a write is in flight', () {
      test(
        'leaves alone bytes that are staged and waiting for their commit, however old',
        () async {
          // Edge case E7: the commit is slow to come (more than the minute of grace
          // after the bytes were staged), and a timed pass runs meanwhile.
          await backend.dispose();
          final slow = DyingMetadataStore(metadata);
          backend = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: slow,
            now: () => clock,
          );
          slow.holdCommit = Completer<void>();
          final write = backend.write('k', bytes(10));
          while ((await data.listStaged()).isEmpty) {
            await Future<void>.delayed(const Duration(milliseconds: 2));
          }
          clock = clock.add(const Duration(minutes: 5));
          await backend.reconcile('');
          slow.holdCommit!.complete();
          await write;
          expect(await backend.read('k'), bytes(10));
          await backend.flush();
          await expectInSync(data, metadata);
        },
      );
    });

    group('files changed from outside the cache, while the cache is used', () {
      test(
        'a look for lost files does not drop the record of a write committed meanwhile',
        () async {
          // Edge case E32. The record is stale (its file was removed from outside), a
          // look judges it lost, and in that moment the application writes the key.
          await backend.write('k', bytes(10, 1));
          await data.delete('k');
          Future<void>? write;
          var looks = 0;
          data.onExists = (key) async {
            // The second look is the one inside the queue, after the record was read.
            if (key != 'k' || ++looks != 2) return null;
            write = backend.write('k', bytes(20, 2));
            while ((await metadata.entry('files', 'k'))?.info.size != 20) {
              await Future<void>.delayed(const Duration(milliseconds: 1));
            }
            return false;
          };
          clock = clock.add(const Duration(hours: 1));
          await backend.reconcile('');
          await write;
          data.onExists = null;
          expect(await backend.read('k'), bytes(20, 2));
          await backend.flush();
          await expectInSync(data, metadata);
        },
      );
    });

    group('files changed from outside the cache', () {
      test('a read that finds no file drops the record, and says so', () async {
        await backend.write('a', bytes(10));
        await backend.write('b', bytes(10));
        await data.delete('a');
        await expectLater(backend.read('a'), throwsA(isA<FileNotFoundError>()));
        expect(await backend.exists('a'), isFalse);
        expect(lost, ['a']);
        expect(await metadata.totalBytes(partition: 'files'), 10);
        await backend.dispose();
        await expectInSync(data, metadata);
      });

      test('a stream read that finds no file does the same', () async {
        await backend.write('a', bytes(10));
        await data.delete('a');
        await expectLater(
          backend.readStream('a').drain<void>(),
          throwsA(isA<FileNotFoundError>()),
        );
        expect(await backend.exists('a'), isFalse);
      });

      test(
        'the timed pass notices a purge from the oldest records, and checks the rest',
        () async {
          for (var i = 0; i < 40; i++) {
            await backend.write('k$i', bytes(10));
          }
          // The OS clears the folder: every file goes, behind the cache's back.
          await data.deletePrefix('');
          clock = clock.add(const Duration(hours: 1));
          await backend.reconcile('');
          // It found records with no file, and rebuilds in the background.
          expect(await backend.rebuilt, isNotNull);
          expect(await backend.list(''), isEmpty);
          expect(await metadata.totalBytes(partition: 'files'), 0);
          expect(lost, isNotEmpty);
        },
      );

      test(
        'files the OS removed while the application was closed are noticed at the next open',
        () async {
          for (var i = 0; i < 40; i++) {
            await backend.write('k$i', bytes(10));
          }
          await backend.dispose();
          // The OS clears the folder while nothing runs. The first timed pass is an
          // hour away, which a short session never reaches: the open looks.
          await data.deletePrefix('');
          backend = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: metadata,
            now: () => clock,
            onLost: lost.add,
          );
          expect(await backend.rebuilt, isNotNull);
          expect(await backend.list(''), isEmpty);
          expect(await metadata.totalBytes(partition: 'files'), 0);
          expect(lost, isNotEmpty);
        },
      );

      test(
        'files removed from outside here and there are found in turn, and dropped without a rebuild',
        () async {
          for (var i = 0; i < 600; i++) {
            await backend.write('k${i.toString().padLeft(3, '0')}', bytes(10));
          }
          // None of the oldest: no sample of those would see them.
          for (final key in ['k100', 'k350', 'k590']) {
            await data.delete(key);
          }
          for (var pass = 0; pass < 3; pass++) {
            await backend.reconcile('');
          }
          expect(lost..sort(), ['k100', 'k350', 'k590']);
          expect(data.lists, 0, reason: 'no rebuild');
          expect(await backend.list(''), hasLength(597));
          expect(await metadata.totalBytes(partition: 'files'), 5970);
        },
      );

      test('files found gone in bulk, in turn, start a rebuild', () async {
        for (var i = 0; i < 300; i++) {
          await backend.write('k${i.toString().padLeft(3, '0')}', bytes(10));
        }
        // A third of them, none of the oldest.
        for (var i = 20; i < 300; i += 3) {
          await data.delete('k${i.toString().padLeft(3, '0')}');
        }
        await backend.reconcile('');
        expect(await backend.rebuilt, isNotNull);
        expect(await backend.list(''), hasLength(300 - 94));
        await expectInSync(data, metadata);
      });

      test('the open looks in turn too, in the background', () async {
        for (var i = 0; i < 40; i++) {
          await backend.write('k${i.toString().padLeft(2, '0')}', bytes(10));
        }
        await backend.dispose();
        await data.delete('k30');
        backend = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: metadata,
          now: () => clock,
          onLost: lost.add,
        );
        await backend.checked;
        expect(lost, ['k30']);
        expect(data.lists, 0, reason: 'no rebuild');
      });

      test('an open of a healthy partition lists nothing', () async {
        for (var i = 0; i < 40; i++) {
          await backend.write('k$i', bytes(10));
        }
        await backend.dispose();
        data.lists = 0;
        backend = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: metadata,
          now: () => clock,
        );
        await backend.rebuilt;
        expect(data.lists, 0);
        expect(await backend.list(''), hasLength(40));
      });

      test(
        'while a lost database is rebuilt, a delete of an object whose record is not back yet stays deleted',
        () async {
          for (var i = 0; i < 300; i++) {
            await backend.write('k${i.toString().padLeft(3, '0')}', bytes(10));
          }
          await backend.dispose();
          await metadata.close();
          // A new database over the same files.
          await cleanUp();
          (factory, cleanUp) = await engine.create();
          metadata = await IdbFileMetadataStore.open(
            factory,
            'meta.db',
            now: () => clock,
          );
          backend = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: metadata,
            now: () => clock,
            rebuildPause: const Duration(milliseconds: 20),
          );
          // The last keys, which the walk reaches last.
          await backend.delete('k299');
          await backend.deletePrefix('k28');
          await backend.copy('k297', 'copy');
          await backend.updateMetadata('k296', metadata: {'a': 'b'});
          await backend.rebuilt;
          expect(await backend.exists('k299'), isFalse);
          expect(await data.exists('k299'), isFalse);
          expect(await backend.list('k28'), isEmpty);
          expect(await backend.read('copy'), bytes(10));
          expect((await backend.head('k296'))!.metadata['a'], 'b');
          await backend.flush();
          await expectInSync(data, metadata);
        },
      );

      test(
        'a rebuild marked needed again while it runs begins again with a new listing, and finishes',
        () async {
          for (var i = 0; i < 300; i++) {
            await backend.write('k${i.toString().padLeft(3, '0')}', bytes(10));
          }
          await backend.dispose();
          await metadata.close();
          await cleanUp();
          (factory, cleanUp) = await engine.create();
          metadata = await IdbFileMetadataStore.open(
            factory,
            'meta.db',
            now: () => clock,
          );
          data.lists = 0;
          backend = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: metadata,
            now: () => clock,
            rebuildPause: const Duration(milliseconds: 20),
          );
          // Files removed from outside, found once the rebuild has begun its walk.
          while ((await metadata.rebuildState('files')).cursor == null) {
            await Future<void>.delayed(const Duration(milliseconds: 2));
          }
          await data.delete('k000');
          await metadata.markRebuildNeeded('files');
          final report = await backend.rebuilt;
          expect(report, isNotNull);
          expect((await metadata.rebuildState('files')).done, isTrue);
          expect(data.lists, 2, reason: 'listed again');
          expect(await backend.list(''), hasLength(299));
        },
      );

      test(
        'a listing is taken after the rebuild it is for is taken, so a mark that comes between is never missed',
        () async {
          for (var i = 0; i < 20; i++) {
            await backend.write('k$i', bytes(10));
          }
          await backend.dispose();
          await metadata.close();
          await cleanUp();
          (factory, cleanUp) = await engine.create();
          metadata = await IdbFileMetadataStore.open(
            factory,
            'meta.db',
            now: () => clock,
          );
          // Right after the files are listed: another tab deletes one of them (its note
          // settled and cleared), and then marks the partition again (its spot check).
          data.afterNextList = () async {
            final note = await metadata.removeLogged('files', 'k7');
            await data.delete('k7');
            await metadata.clearOperations([note]);
            await metadata.markRebuildNeeded('files');
          };
          backend = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: metadata,
            now: () => clock,
          );
          await backend.rebuilt;
          expect(await metadata.get('files', 'k7'), isNull);
          await backend.flush();
          await expectInSync(data, metadata);
        },
      );

      test(
        'an open where one process owns the stores takes up a rebuild whose runner was killed, without waiting for its lease',
        () async {
          for (var i = 0; i < 20; i++) {
            await backend.write('k$i', bytes(10));
          }
          await backend.dispose();
          await metadata.close();
          await cleanUp();
          (factory, cleanUp) = await engine.create();
          metadata = await IdbFileMetadataStore.open(
            factory,
            'meta.db',
            now: () => clock,
          );
          // The process before was killed in the middle of the rebuild: its runner
          // (another connection) wrote a page, and its lease is fresh.
          final killed = await IdbFileMetadataStore.open(
            factory,
            'meta.db',
            now: () => clock,
          );
          final never = Completer<void>();
          Stream<DataEntry> stalled() async* {
            final files = await data.list('')
              ..sort((a, b) => a.key.compareTo(b.key));
            for (final (i, file) in files.indexed) {
              yield file;
              if (i == 1) await never.future;
            }
          }

          final dead = killed.rebuild('files', stalled(), pageSize: 1);
          while ((await metadata.rebuildState('files')).cursor == null) {
            await Future<void>.delayed(const Duration(milliseconds: 2));
          }
          expect((await metadata.rebuildState('files')).heldElsewhere, isTrue);
          backend = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: metadata,
            now: () => clock,
          );
          expect(await backend.rebuilt, isNotNull);
          expect((await metadata.rebuildState('files')).done, isTrue);
          expect(await backend.list(''), hasLength(20));
          never.complete();
          await dead;
          await killed.close();
        },
      );

      test('the timed pass of a healthy partition lists nothing', () async {
        for (var i = 0; i < 40; i++) {
          await backend.write('k$i', bytes(10));
        }
        clock = clock.add(const Duration(hours: 1));
        await backend.reconcile('');
        expect(data.lists, 0);
        expect(await backend.list(''), hasLength(40));
      });

      test(
        'a delete of a key with a file put there from outside, and no record, removes the file',
        () async {
          await data.write('stray', bytes(20));
          expect(await backend.exists('stray'), isFalse);
          await backend.delete('stray');
          expect(await data.exists('stray'), isFalse);
          await expectLater(
            backend.read('stray'),
            throwsA(isA<FileNotFoundError>()),
          );
          await data.write('dir/stray', bytes(20));
          await backend.deletePrefix('dir/');
          expect(await data.exists('dir/stray'), isFalse);
        },
      );

      test(
        'a file put at a key behind the cache\'s back is not an object until a rebuild adopts it',
        () async {
          await data.write('orphan', bytes(20));
          expect(await backend.exists('orphan'), isFalse);
          expect(await backend.list(''), isEmpty);
          // Marked, and then listed: the order a rebuild must have.
          await metadata.markRebuildNeeded('files');
          await metadata.rebuild(
            'files',
            Stream.fromIterable(await data.list('')),
          );
          data.lists = 0;
          expect(await backend.exists('orphan'), isTrue);
          expect(await backend.read('orphan'), bytes(20));
          expect(await metadata.totalBytes(partition: 'files'), 20);
        },
      );
    });

    group('a database that was lost', () {
      /// The files of [n] objects, and then a database that knows none of them, as
      /// after a loss: a new store over the same files.
      Future<IdbFileMetadataStore> loseTheDatabase(int n) async {
        for (var i = 0; i < n; i++) {
          await backend.write(
            'k${i.toString().padLeft(4, '0')}',
            bytes(10 + i % 7, i),
          );
        }
        await backend.dispose();
        return IdbFileMetadataStore.open(
          factory,
          'lost.db',
          now: () => clock.add(const Duration(hours: 1)),
          useWindow: Duration.zero,
        );
      }

      test(
        'is rebuilt in the background, and open does not wait for it',
        () async {
          final fresh = await loseTheDatabase(300);
          addTearDown(fresh.close);
          RebuildReport? told;
          final next = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: fresh,
            rebuildPause: const Duration(milliseconds: 5),
            onRebuilt: (report) => told = report,
          );
          addTearDown(next.dispose);
          // Open has returned; the records are not all back.
          expect(await fresh.count('files'), lessThan(300));

          final report = await next.rebuilt;

          expect(report, const RebuildReport(added: 300));
          expect(told, report);
          expect(await fresh.count('files'), 300);
          expect((await fresh.rebuildState('files')).done, isTrue);
          await next.dispose();
          await expectInSync(data, fresh);
        },
      );

      test(
        'an object looked up before the rebuild reaches it is found, and its record made there and then',
        () async {
          final fresh = await loseTheDatabase(600);
          addTearDown(fresh.close);
          final next = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: fresh,
            // Slow, so that the lookups below come first.
            rebuildPause: const Duration(seconds: 5),
          );
          addTearDown(next.dispose);

          // The last key, which a rebuild in key order reaches last.
          final info = await next.head('k0599');

          expect(
            info,
            isNotNull,
            reason: 'the file is there: only its record was lost',
          );
          expect(info!.size, 10 + 599 % 7);
          expect(await next.exists('k0598'), isTrue);
          expect(await next.read('k0599'), bytes(10 + 599 % 7, 599));
          expect(await next.exists('nope'), isFalse);
          expect((await fresh.rebuildState('files')).done, isFalse);
        },
      );

      test(
        'a rebuild cut short by a close goes on from where it stopped at the next open',
        () async {
          final fresh = await loseTheDatabase(1200);
          addTearDown(fresh.close);
          final first = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: fresh,
            rebuildPause: const Duration(milliseconds: 200),
          );
          // The application is closed with the rebuild under way.
          await Future<void>.delayed(const Duration(milliseconds: 100));
          await first.dispose();
          final stopped = await fresh.rebuildState('files');
          expect(stopped.done, isFalse);
          expect(stopped.cursor, isNotNull);
          expect(stopped.soFar.added, inInclusiveRange(1, 1199));

          final second = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: fresh,
            rebuildPause: Duration.zero,
          );
          addTearDown(second.dispose);
          final report = await second.rebuilt;

          expect(report, const RebuildReport(added: 1200));
          expect(await fresh.count('files'), 1200);
          await second.dispose();
          await expectInSync(data, fresh);
        },
      );

      test(
        'once it is rebuilt, a lookup of a key with no record does not look for a file',
        () async {
          // The rebuild is done (setUp waited for it): a file with no record is not an
          // object, as it is not at any other time.
          await data.write('stray', bytes(5));
          expect(await backend.head('stray'), isNull);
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
          final prefixed = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: metadata,
            keyPrefix: 'user/u1/',
          );
          addTearDown(prefixed.dispose);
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
          final reporting = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: metadata,
            onError: (error, _) => errors.add(error),
          );
          addTearDown(reporting.dispose);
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
          expect(data.lists, 0, reason: 'and the files are never listed');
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
