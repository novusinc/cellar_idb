import 'dart:async';
import 'dart:typed_data';

import 'package:cellar/cellar.dart';
import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_shim/idb_shim.dart';
import 'package:test/test.dart';

import 'dying_metadata_store.dart';
import 'engines.dart';
import 'faulty_data_store.dart';
import 'in_sync.dart';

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

/// Counts the listings of the files, which nothing but a repair may ask for, and lets
/// a test step in at the moments a race needs.
class CountingData extends FaultyDataStore {
  CountingData(super.inner);

  int lists = 0;

  /// Where the last listing in key order began: after this key.
  String? lastAfter;

  /// Run once, while the next listing is being taken: after `list` has listed and
  /// before it hands the listing back, or after `listInOrder` has begun and before
  /// its first entry.
  Future<void> Function()? afterNextList;

  /// Asked before each look at whether a file exists: an answer of its own, or null
  /// for the real one.
  Future<bool?> Function(String key)? onExists;

  @override
  Future<bool> exists(String key) async {
    final answer = await onExists?.call(key);
    return answer ?? super.exists(key);
  }

  /// Asked before each look at whether an object is staged: an answer of its own, or
  /// null for the real one.
  Future<bool?> Function(String id)? onIsStaged;

  @override
  Future<bool> isStaged(String id) async {
    final answer = await onIsStaged?.call(id);
    return answer ?? super.isStaged(id);
  }

  /// When set, a staging of bytes waits for it once they are on the disk, before it
  /// hands back their id.
  Completer<void>? holdStaging;

  @override
  Future<StagedObject> stageBytes(Uint8List bytes) async {
    final staged = await super.stageBytes(bytes);
    final hold = holdStaging;
    if (hold != null) await hold.future;
    return staged;
  }

  /// Run before each promotion, with the staged object's id.
  Future<void> Function(String id)? beforePromote;

  /// How many promotions are under way now, and the most there have been at once.
  int promotesNow = 0;
  int promotesMost = 0;

  /// How many promotions each key has had.
  final Map<String, int> promoteCalls = {};

  /// How long each promotion takes before it happens, so that others can overlap it.
  Duration promoteTakes = Duration.zero;

  /// Keys whose next promotion fails, as a disk error does (once each).
  final Set<String> failPromoteOf = {};

  @override
  Future<bool> promote(String id, String key) async {
    promotesNow++;
    if (promotesNow > promotesMost) promotesMost = promotesNow;
    promoteCalls[key] = (promoteCalls[key] ?? 0) + 1;
    try {
      await beforePromote?.call(id);
      if (promoteTakes > Duration.zero) {
        await Future<void>.delayed(promoteTakes);
      }
      if (failPromoteOf.remove(key)) throw WriteError(key);
      return await super.promote(id, key);
    } finally {
      promotesNow--;
    }
  }

  @override
  Stream<DataEntry> listInOrder({String prefix = '', String? after}) async* {
    lists++;
    lastAfter = after;
    var hook = afterNextList;
    afterNextList = null;
    await for (final entry in super.listInOrder(prefix: prefix, after: after)) {
      if (hook != null) {
        await hook();
        hook = null;
      }
      yield entry;
    }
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

/// A new, empty data store for a test, and what to call when the test is over.
typedef NewDataStore = Future<(DataStore, Future<void> Function())> Function();

/// Files outside the data store, where there are paths (native): what an import takes.
abstract interface class OutsideFiles {
  /// Writes [bytes] to a new file outside the data store, and returns its path.
  Future<String> create(Uint8List bytes);

  /// Whether a file is at [path].
  Future<bool> exists(String path);

  /// The bytes of the file at [path].
  Future<Uint8List> read(String path);
}

/// The contract of [ComposedBackend], run over [engine]'s database and the data stores
/// [newData] makes: files on the VM, OPFS in a browser. The tests of imports run only
/// with [outside].
void runBackendBattery(
  Engine engine, {
  required NewDataStore newData,
  OutsideFiles? outside,
}) {
  late IdbFactory factory;
  late Future<void> Function() cleanUp;
  late Future<void> Function() dropData;
  late IdbFileMetadataStore metadata;
  late CountingData data;
  late ComposedBackend backend;
  final lost = <String>[];
  var clock = DateTime.now().toUtc();

  setUp(() async {
    (factory, cleanUp) = await engine.create();
    final DataStore store;
    (store, dropData) = await newData();
    clock = DateTime.now().toUtc();
    lost.clear();
    metadata = await IdbFileMetadataStore.open(
      factory,
      'meta.db',
      now: () => clock,
      useWindow: Duration.zero,
    );
    data = CountingData(store);
    backend = await ComposedBackend.open(
      partition: 'files',
      data: data,
      metadata: metadata,
      now: () => clock,
      onLost: lost.add,
    );
    // A new database: the partition's repair finds nothing, and is done.
    await backend.repaired;
    data.lists = 0;
  });

  tearDown(() async {
    await backend.dispose();
    await metadata.close();
    await cleanUp();
    await dropData();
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

    test('an overwrite changes the bytes, the record and the total', () async {
      await backend.write('k', bytes(100));
      await backend.write('k', bytes(30, 5));
      expect(await backend.read('k'), bytes(30, 5));
      expect((await backend.head('k'))!.size, 30);
      expect(await metadata.totalBytes(partition: 'files'), 30);
      expect(await metadata.count('files'), 1);
    });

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

    test(
      'a move-import takes the file and makes the record',
      () async {
        final source = await outside!.create(bytes(64));
        await backend.importFile(
          'imported',
          source,
          move: true,
          options: const WriteOptions(contentType: 'video/mp4'),
        );
        expect(await outside.exists(source), isFalse);
        expect((await backend.head('imported'))!.size, 64);
        expect((await backend.head('imported'))!.contentType, 'video/mp4');
        expect(await backend.read('imported'), bytes(64));
      },
      skip: outside == null ? 'a browser has no paths to import' : false,
    );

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

  group('the settles of a burst', () {
    /// A write of [key] that is at its promotion and held there, so that what is begun
    /// next waits in the queue behind it: its settle is the entry in hand.
    Future<(Future<void>, Completer<void>)> holdTheQueue() async {
      final hold = Completer<void>();
      data.holdPromote = hold;
      final first = backend.write('held', bytes(5));
      while (data.promotesNow == 0) {
        await Future<void>.delayed(const Duration(milliseconds: 1));
      }
      return (first, hold);
    }

    /// Waits until [n] records are committed: every write begun has reached its settle.
    Future<void> committed(int n) async {
      while (await metadata.count('files') < n) {
        await Future<void>.delayed(const Duration(milliseconds: 2));
      }
    }

    test("a burst's settles run together, at most sixteen at once", () async {
      // Edge case E40: one settle at a time made a write wait for the whole burst.
      data.promoteTakes = const Duration(milliseconds: 10);
      final (first, hold) = await holdTheQueue();
      final others = [
        for (var i = 0; i < 49; i++)
          backend.write('k${i.toString().padLeft(2, '0')}', bytes(10, i)),
      ];
      await committed(50);
      hold.complete();
      await Future.wait([first, ...others]);
      expect(
        data.promotesMost,
        16,
        reason: '49 were waiting: sixteen at a time',
      );
      for (var i = 0; i < 49; i++) {
        expect(
          await backend.read('k${i.toString().padLeft(2, '0')}'),
          bytes(10, i),
        );
      }
      await backend.flush();
      await expectInSync(data, metadata);
    });

    test('a write alone is settled at once, one at a time', () async {
      data.promoteTakes = const Duration(milliseconds: 5);
      await backend.write('a', bytes(5));
      await backend.write('b', bytes(5));
      expect(data.promotesMost, 1);
    });

    test(
      'a key written twice in a burst is settled once, and the others are not held up',
      () async {
        final (first, hold) = await holdTheQueue();
        final twice = [
          backend.write('x', bytes(10, 1)),
          backend.write('x', bytes(10, 2)),
          backend.write('y', bytes(10, 3)),
        ];
        await committed(3);
        data.promoteCalls.clear();
        hold.complete();
        await Future.wait([first, ...twice]);
        expect(data.promoteCalls['x'], 1);
        expect(await backend.read('y'), bytes(10, 3));
        expect(await backend.read('x'), anyOf([bytes(10, 1), bytes(10, 2)]));
        expect(
          await data.listStaged(),
          isEmpty,
          reason: 'the other write was discarded',
        );
        await backend.flush();
        await expectInSync(data, metadata);
      },
    );

    test(
      'a settle that fails fails its own writes only, and is done again by the next read',
      () async {
        // Edge case E5, for a key in a group.
        final (first, hold) = await holdTheQueue();
        data.failPromoteOf.add('k2');
        final results = [
          for (var i = 0; i < 5; i++)
            backend
                .write('k$i', bytes(10, i))
                .then<Object?>((_) => null, onError: (Object e) => e),
        ];
        await committed(6);
        hold.complete();
        await first;
        final outcomes = await Future.wait(results);
        expect(
          [for (final o in outcomes) o == null],
          [true, true, false, true, true],
        );
        expect(outcomes[2], isA<WriteError>());
        for (var i = 0; i < 5; i++) {
          expect(await backend.read('k$i'), bytes(10, i), reason: 'k$i');
        }
        await backend.flush();
        await expectInSync(data, metadata);
      },
    );

    test(
      'a prefix delete in the queue between the settles of a burst leaves what it should',
      () async {
        final (first, hold) = await holdTheQueue();
        final before = [
          for (var i = 0; i < 20; i++) backend.write('p/old$i', bytes(10, i)),
        ];
        await committed(21);
        // Its records go at once; its file operation waits in the queue.
        final deleted = backend.deletePrefix('p/');
        await committed(1);
        // Written after, while the prefix delete still waits in the queue.
        final after = [
          for (var i = 0; i < 20; i++)
            backend.write('p/new$i', bytes(10, 50 + i)),
        ];
        await committed(21);
        hold.complete();
        await Future.wait([first, ...before, deleted, ...after]);
        for (var i = 0; i < 20; i++) {
          expect(await backend.exists('p/old$i'), isFalse, reason: 'old$i');
          expect(
            await backend.read('p/new$i'),
            bytes(10, 50 + i),
            reason: 'new$i',
          );
        }
        await backend.flush();
        await expectInSync(data, metadata);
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

    group('withMd5', () {
      Future<List<String>> keysWith(String md5) async => [
        for (final info in await backend.withMd5(md5)) info.key,
      ];

      test(
        'finds the objects written with that digest, whichever way they were made, and no other',
        () async {
          await backend.write(
            'a',
            bytes(10),
            const WriteOptions(metadata: {md5MetadataKey: 'AAA'}),
          );
          await backend.write(
            'b',
            bytes(10),
            const WriteOptions(metadata: {md5MetadataKey: 'BBB'}),
          );
          await backend.write('none', bytes(10));
          await backend.copy('a', 'copy');
          await backend.writeStream(
            'streamed',
            Stream.value(bytes(10)),
            const WriteOptions(metadata: {md5MetadataKey: 'AAA'}),
          );

          expect(await keysWith('AAA'), ['a', 'copy', 'streamed']);
          expect(await keysWith('BBB'), ['b']);
          expect(await keysWith('ZZZ'), isEmpty);
          final found = (await backend.withMd5('BBB')).single;
          expect(found.metadata[md5MetadataKey], 'BBB');
          expect(found.size, 10);
        },
      );

      test(
        'follows what changes the metadata, a delete and a rewrite',
        () async {
          await backend.write(
            'k',
            bytes(10),
            const WriteOptions(metadata: {md5MetadataKey: 'AAA'}),
          );
          expect(await keysWith('AAA'), ['k']);

          await backend.patchMetadata('k', {md5MetadataKey: 'BBB'});
          expect(await keysWith('AAA'), isEmpty);
          expect(await keysWith('BBB'), ['k']);

          await backend.updateMetadata('k', metadata: {md5MetadataKey: 'CCC'});
          expect(await keysWith('BBB'), isEmpty);
          expect(await keysWith('CCC'), ['k']);

          await backend.write(
            'k',
            bytes(11),
            const WriteOptions(metadata: {md5MetadataKey: 'DDD'}),
          );
          expect(await keysWith('CCC'), isEmpty);
          expect(await keysWith('DDD'), ['k']);

          await backend.patchMetadata('k', {md5MetadataKey: null});
          expect(await keysWith('DDD'), isEmpty);

          await backend.patchMetadata('k', {md5MetadataKey: 'EEE'});
          await backend.delete('k');
          expect(await keysWith('EEE'), isEmpty);
        },
      );

      test(
        'a prefix delete takes the objects under it out of the index',
        () async {
          for (final key in ['x/1', 'x/2', 'y/1']) {
            await backend.write(
              key,
              bytes(10),
              const WriteOptions(metadata: {md5MetadataKey: 'AAA'}),
            );
          }
          await backend.deletePrefix('x/');
          expect(await keysWith('AAA'), ['y/1']);
        },
      );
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

    test(
      'a staging under way is not taken for a leftover, however old it looks',
      () async {
        // Edge case E33: the bytes are on the disk, and the backend does not know
        // their id yet. A real leftover beside them waits for the next look.
        final leftover = await data.stageBytes(bytes(5));
        data.holdStaging = Completer<void>();
        final write = backend.write('k', bytes(10));
        while ((await data.listStaged()).length < 2) {
          await Future<void>.delayed(const Duration(milliseconds: 2));
        }
        clock = clock.add(const Duration(minutes: 5));
        await backend.reconcile('');
        expect(await data.isStaged(leftover.id), isTrue);
        data.holdStaging!.complete();
        data.holdStaging = null;
        await write;
        expect(await backend.read('k'), bytes(10));
        // Nothing is being staged now: the leftover goes.
        await backend.reconcile('');
        expect(await data.listStaged(), isEmpty);
        await backend.flush();
        await expectInSync(data, metadata);
      },
    );

    test(
      'a write whose staged bytes another process removed fails, and leaves nothing at the key',
      () async {
        // Edge case E35: another tab took the staging for a leftover (its grace was
        // shorter than the write took) between the commit and the rename.
        await backend.write('k', bytes(20, 1));
        data.beforePromote = (id) async {
          data.beforePromote = null;
          await data.discardStaged(id);
        };
        await expectLater(
          backend.write('k', bytes(10, 2)),
          throwsA(
            isA<WriteError>().having(
              (e) => e.cause,
              'cause',
              isA<StagedBytesLost>(),
            ),
          ),
        );
        expect(await backend.head('k'), isNull);
        expect(await data.exists('k'), isFalse);
        await backend.flush();
        await expectInSync(data, metadata);
      },
    );

    test(
      'a write whose staged bytes another process removed fails, even when the previous object had the same size',
      () async {
        // Edge case E35, made exact by the checksum: the key's bytes are summed.
        await backend.write('k', bytes(10, 1));
        data.beforePromote = (id) async {
          data.beforePromote = null;
          await data.discardStaged(id);
        };
        await expectLater(
          backend.write('k', bytes(10, 2)),
          throwsA(
            isA<WriteError>().having(
              (e) => e.cause,
              'cause',
              isA<StagedBytesLost>(),
            ),
          ),
        );
        expect(await backend.head('k'), isNull);
        expect(await data.exists('k'), isFalse);
      },
    );

    test(
      'a write whose bytes another settle put in place first succeeds',
      () async {
        // The other side of edge case E35: a read, or another tab, settled the key
        // between the commit and this write's own rename.
        await backend.write('k', bytes(20, 1));
        data.beforePromote = (id) async {
          data.beforePromote = null;
          await data.promote(id, 'k');
        };
        await backend.write('k', bytes(10, 2));
        expect(await backend.read('k'), bytes(10, 2));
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

    test(
      'a look for a lost file that races another tab\'s rename keeps the record',
      () async {
        // Edge case E34. Another tab committed a write of the key and has not renamed
        // its bytes yet; this tab reads the key, finds nothing, and looks for a lost
        // file. The other tab's rename lands right after the first look.
        final staged = await data.stageBytes(bytes(10, 3));
        await metadata.commitStaged(
          'files',
          ObjectInfo(key: 'k', size: 10, lastModified: staged.modified),
          staged: staged.id,
        );
        var looked = false;
        Future<void> renamedByTheOtherTab() async {
          looked = true;
          await data.promote(staged.id, 'k');
        }

        data.onExists = (key) async {
          if (looked || key != 'k') return null;
          final there = await data.stat('k') != null;
          await renamedByTheOtherTab();
          return there;
        };
        data.onIsStaged = (id) async {
          if (looked || id != staged.id) return null;
          final waiting = (await data.listStaged()).any((o) => o.id == id);
          await renamedByTheOtherTab();
          return waiting;
        };
        await expectLater(backend.read('k'), throwsA(isA<FileNotFoundError>()));
        data
          ..onExists = null
          ..onIsStaged = null;
        expect(looked, isTrue);
        expect(lost, isEmpty);
        expect((await backend.head('k'))?.size, 10);
        expect(await backend.read('k'), bytes(10, 3));
        // The other tab's note, replayed as its own recovery would.
        await backend.recover();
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
        // It found records with no file, and repairs in the background.
        expect(await backend.repaired, isNotNull);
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
        expect(await backend.repaired, isNotNull);
        expect(await backend.list(''), isEmpty);
        expect(await metadata.totalBytes(partition: 'files'), 0);
        expect(lost, isNotEmpty);
      },
    );

    group('the sweep', () {
      /// The application opened again: a backend that sweeps at its open.
      Future<void> reopen({Duration pause = Duration.zero}) async {
        await backend.dispose();
        backend = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: metadata,
          now: () => clock,
          onLost: lost.add,
          repairPause: pause,
        );
      }

      test(
        'at the open, finds files removed from outside here and there, and a file added',
        () async {
          for (var i = 0; i < 600; i++) {
            await backend.write('k${i.toString().padLeft(3, '0')}', bytes(10));
          }
          // None of the oldest: no sample of those would see them.
          for (final key in ['k100', 'k350', 'k590']) {
            await data.delete(key);
          }
          await data.write('k999', bytes(7));
          await reopen();
          await backend.checked;
          final state = await metadata.repairState('files');
          expect(state.done, isTrue);
          expect(state.sweep, isTrue);
          expect(state.soFar.dropped, 3);
          expect(state.soFar.added, 1);
          expect(await backend.list(''), hasLength(598));
          await expectInSync(data, metadata);
        },
      );

      test('at the open, sweeps the whole partition, however many pages', () async {
        for (var i = 0; i < 400; i++) {
          await backend.write('k${i.toString().padLeft(3, '0')}', bytes(10));
        }
        // 300 records to drop: six pages of 50 writes, more than a step used to be.
        // Not the oldest, which the open looks at first (a loss there is a repair
        // after a loss, not a sweep).
        for (var i = 100; i < 400; i++) {
          await data.delete('k${i.toString().padLeft(3, '0')}');
        }
        await reopen();
        await backend.checked;
        expect((await metadata.repairState('files')).soFar.dropped, 300);
        expect(await backend.list(''), hasLength(100));
      });

      test(
        'one the application closed in the middle of goes on at the next open from where it stopped',
        () async {
          for (var i = 0; i < 400; i++) {
            await backend.write('k${i.toString().padLeft(3, '0')}', bytes(10));
          }
          for (var i = 100; i < 400; i++) {
            await data.delete('k${i.toString().padLeft(3, '0')}');
          }
          await reopen(pause: const Duration(milliseconds: 20));
          while ((await metadata.repairState('files')).cursor == null) {
            await Future<void>.delayed(const Duration(milliseconds: 2));
          }
          await backend.dispose();
          final cut = await metadata.repairState('files');
          expect(cut.done, isFalse);
          await reopen();
          await backend.checked;
          expect(
            data.lastAfter,
            cut.cursor,
            reason: 'listed only what is left',
          );
          expect((await metadata.repairState('files')).done, isTrue);
          expect(await backend.list(''), hasLength(100));
        },
      );

      test(
        'takes a file of another size than its summed bytes for damage: the object goes',
        () async {
          // Edge case E38: a torn file is not taken for a new version of the object.
          await backend.write('k', bytes(100, 1));
          await data.inner.write(
            'k',
            Uint8List.sublistView(bytes(100, 1), 0, 60),
          );
          await reopen();
          await backend.checked;
          await backend.flush();
          expect(await backend.head('k'), isNull);
          expect(await data.exists('k'), isFalse);
          expect(lost, ['k']);
          await expectInSync(data, metadata);
        },
      );

      test(
        'takes the size of a file whose bytes were never summed (an import)',
        () async {
          await backend.importFile('k', await outside!.create(bytes(100, 1)));
          await data.inner.write('k', bytes(60, 2));
          await reopen();
          await backend.checked;
          expect((await backend.head('k'))!.size, 60);
          expect(await backend.read('k'), bytes(60, 2));
        },
        skip: outside == null ? 'a browser has no paths to import' : false,
      );

      test(
        'repaired waits for a sweep a timed pass asked for, though its repair has not begun',
        () async {
          // Edge case E39: reconcile returns while the sweep it started is still reading
          // where the last one stood; repaired used to return at once then.
          for (var i = 0; i < 120; i++) {
            await backend.write('k${i.toString().padLeft(3, '0')}', bytes(10));
          }
          for (final key in ['k050', 'k060', 'k070']) {
            await data.delete(key);
          }
          await backend.dispose();
          backend = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: metadata,
            now: () => clock,
            sweepEvery: Duration.zero,
            checkOnOpen: false,
          );
          await backend.reconcile('');
          await backend.repaired;
          // The sweep has dropped them by now, not later.
          expect(await metadata.list('files', ''), hasLength(117));
          expect(await metadata.count('files'), 117);
        },
      );

      test(
        'a timed pass begins one only sweepEvery after the last finished',
        () async {
          await backend.write('k', bytes(1));
          await reopen();
          await backend.checked;
          data.lists = 0;
          await backend.reconcile('');
          await backend.checked;
          expect(data.lists, 0, reason: 'the open swept a moment ago');
          clock = clock.add(const Duration(days: 1, minutes: 1));
          await backend.reconcile('');
          await backend.checked;
          expect(data.lists, 1, reason: 'a day later');
        },
      );
    });

    test(
      'an open lists a healthy partition once, in the background, to sweep it; without checkOnOpen, not at all',
      () async {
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
        await backend.checked;
        expect(data.lists, 1);
        await backend.dispose();
        data.lists = 0;
        backend = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: metadata,
          now: () => clock,
          checkOnOpen: false,
        );
        await backend.repaired;
        expect(data.lists, 0);
        expect(await backend.list(''), hasLength(40));
      },
    );

    test(
      'while a lost database is repaired, a delete of an object whose record is not back yet stays deleted',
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
          repairPause: const Duration(milliseconds: 20),
        );
        // The last keys, which the walk reaches last.
        await backend.delete('k299');
        await backend.deletePrefix('k28');
        await backend.copy('k297', 'copy');
        await backend.updateMetadata('k296', metadata: {'a': 'b'});
        await backend.repaired;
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
      'a repair marked needed again while it runs begins again with a new listing, and finishes',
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
          repairPause: const Duration(milliseconds: 20),
        );
        // Files removed from outside, found once the repair has begun its walk.
        while ((await metadata.repairState('files')).cursor == null) {
          await Future<void>.delayed(const Duration(milliseconds: 2));
        }
        await data.delete('k000');
        await metadata.markRepairNeeded('files');
        final report = await backend.repaired;
        expect(report, isNotNull);
        expect((await metadata.repairState('files')).done, isTrue);
        expect(data.lists, 2, reason: 'listed again');
        expect(await backend.list(''), hasLength(299));
      },
    );

    test(
      'a mark while the listing is taken stops the run at its next page, and the repair begins again with a new listing',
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
          await metadata.markRepairNeeded('files');
        };
        backend = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: metadata,
          now: () => clock,
        );
        await backend.repaired;
        expect(await metadata.get('files', 'k7'), isNull);
        await backend.flush();
        await expectInSync(data, metadata);
      },
    );

    group('one repair at a time, by the lock', () {
      /// The files of [n] objects, and a new database over them: a loss.
      Future<void> loseTheDatabase(int n) async {
        for (var i = 0; i < n; i++) {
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
      }

      test(
        'a second backend over the same database waits for the lock, and finds the repair done',
        () async {
          await loseTheDatabase(200);
          backend = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: metadata,
            now: () => clock,
            repairPause: const Duration(milliseconds: 10),
          );
          // A connection of its own, as another tab's; closed before the database is
          // deleted at the end (a browser waits for every connection to close first).
          final secondStore = await IdbFileMetadataStore.open(
            factory,
            'meta.db',
            now: () => clock,
          );
          final second = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: secondStore,
            now: () => clock,
          );
          // The second waits for the lock, and when it has it finds the work done.
          expect(await backend.repaired, isNotNull);
          expect(await second.repaired, isNotNull);
          expect(data.lists, 1, reason: 'one listing, by the first');
          expect((await metadata.repairState('files')).done, isTrue);
          await second.dispose();
          await secondStore.close();
        },
      );

      test(
        'a backend that is disposed gives the lock up, and another takes the repair on',
        () async {
          await loseTheDatabase(200);
          backend = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: metadata,
            now: () => clock,
            repairPause: const Duration(milliseconds: 10),
          );
          while ((await metadata.repairState('files')).cursor == null) {
            await Future<void>.delayed(const Duration(milliseconds: 2));
          }
          await backend.dispose();
          backend = await ComposedBackend.open(
            partition: 'files',
            data: data,
            metadata: metadata,
            now: () => clock,
          );
          expect(await backend.repaired, isNotNull);
          expect((await metadata.repairState('files')).done, isTrue);
          expect(await backend.list(''), hasLength(200));
        },
      );
    });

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
      'a file put at a key behind the cache\'s back is not an object until a repair adopts it',
      () async {
        await data.write('orphan', bytes(20));
        expect(await backend.exists('orphan'), isFalse);
        expect(await backend.list(''), isEmpty);
        // Marked, and then listed: the order a repair must have.
        await metadata.markRepairNeeded('files');
        await metadata.repair(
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
      // Deleted when the test is over, after the test's own close of it (which it
      // registers later, so runs first).
      await factory.deleteDatabase('lost.db');
      addTearDown(() => factory.deleteDatabase('lost.db'));
      return IdbFileMetadataStore.open(
        factory,
        'lost.db',
        now: () => clock.add(const Duration(hours: 1)),
        useWindow: Duration.zero,
      );
    }

    test(
      'is repaired in the background, and open does not wait for it',
      () async {
        final fresh = await loseTheDatabase(300);
        addTearDown(fresh.close);
        RepairReport? told;
        final next = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: fresh,
          repairPause: const Duration(milliseconds: 5),
          onRepaired: (report) => told = report,
        );
        addTearDown(next.dispose);
        // Open has returned; the records are not all back.
        expect(await fresh.count('files'), lessThan(300));

        final report = await next.repaired;

        expect(report, const RepairReport(added: 300));
        expect(told, report);
        expect(await fresh.count('files'), 300);
        expect((await fresh.repairState('files')).done, isTrue);
        await next.dispose();
        await expectInSync(data, fresh);
      },
    );

    test(
      'an object looked up before the repair reaches it is found, and its record made there and then',
      () async {
        final fresh = await loseTheDatabase(600);
        addTearDown(fresh.close);
        final next = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: fresh,
          // Slow, so that the lookups below come first.
          repairPause: const Duration(seconds: 5),
        );
        addTearDown(next.dispose);

        // The last key, which a repair in key order reaches last.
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
        expect((await fresh.repairState('files')).done, isFalse);
      },
    );

    test(
      'a repair cut short by a close goes on from where it stopped at the next open',
      () async {
        final fresh = await loseTheDatabase(1200);
        addTearDown(fresh.close);
        final first = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: fresh,
          repairPause: const Duration(milliseconds: 200),
        );
        // The application is closed with the repair under way.
        await Future<void>.delayed(const Duration(milliseconds: 100));
        await first.dispose();
        final stopped = await fresh.repairState('files');
        expect(stopped.done, isFalse);
        expect(stopped.cursor, isNotNull);
        expect(stopped.soFar.added, inInclusiveRange(1, 1199));

        final second = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: fresh,
          repairPause: Duration.zero,
        );
        addTearDown(second.dispose);
        final report = await second.repaired;

        expect(report, const RepairReport(added: 1200));
        expect(await fresh.count('files'), 1200);
        await second.dispose();
        await expectInSync(data, fresh);
      },
    );

    test(
      'once it is repaired, a lookup of a key with no record does not look for a file',
      () async {
        // The repair is done (setUp waited for it): a file with no record is not an
        // object, as it is not at any other time.
        await data.write('stray', bytes(5));
        expect(await backend.head('stray'), isNull);
      },
    );
  });

  group('the checksum', () {
    /// The application closed and opened again: a backend that has checked nothing yet.
    /// Without the open's sweep, which finds a file of another size by itself: here a
    /// read is what finds the damage.
    Future<void> nextSession({bool checkEveryRead = false}) async {
      await backend.dispose();
      backend = await ComposedBackend.open(
        partition: 'files',
        data: data,
        metadata: metadata,
        checkEveryRead: checkEveryRead,
        checkOnOpen: false,
        now: () => clock,
        onLost: lost.add,
      );
    }

    test(
      'a large write whose staging fails while its bytes are summed fails with that error, and no other',
      () async {
        // Summed a slice at a time, so the staging can fail before it is awaited.
        data.dead = true;
        await expectLater(
          backend.write('k', bytes(1 << 20)),
          throwsA(isA<Killed>()),
        );
        data.dead = false;
        expect(await backend.head('k'), isNull);
      },
    );

    test(
      'a write records the CRC-32 of its bytes, a stream write and a copy too',
      () async {
        await backend.write('a', bytes(1000, 1));
        await backend.writeStream(
          'b',
          Stream.fromIterable([bytes(300, 2), bytes(5, 3)]),
        );
        await backend.copy('a', 'c');
        expect(
          (await metadata.entry('files', 'a'))!.checksum,
          Checksum.of(bytes(1000, 1)),
        );
        expect(
          (await metadata.entry('files', 'b'))!.checksum,
          Checksum.of([...bytes(300, 2), ...bytes(5, 3)]),
        );
        expect(
          (await metadata.entry('files', 'c'))!.checksum,
          Checksum.of(bytes(1000, 1)),
        );
        expect(await backend.read('a'), bytes(1000, 1));
      },
    );

    test(
      'a file changed from outside to other bytes of the same size fails a whole read, and its object goes',
      () async {
        await backend.write('k', bytes(100, 1));
        await data.inner.write('k', bytes(100, 2));
        await nextSession();
        await expectLater(
          backend.read('k'),
          throwsA(isA<CorruptedFileError>()),
        );
        expect(await backend.head('k'), isNull);
        expect(await data.exists('k'), isFalse);
        expect(lost, ['k']);
        expect(await metadata.totalBytes(partition: 'files'), 0);
        await backend.flush();
        await expectInSync(data, metadata);
      },
    );

    test('a file torn short fails a whole read the same way', () async {
      await backend.write('k', bytes(100, 1));
      await data.inner.write('k', Uint8List.sublistView(bytes(100, 1), 0, 60));
      await nextSession();
      await expectLater(backend.read('k'), throwsA(isA<CorruptedFileError>()));
      expect(await backend.head('k'), isNull);
    });

    test(
      'a stream read of a damaged file fails at its end, after the bytes, and its object goes',
      () async {
        await backend.write('k', bytes(100, 1));
        await data.inner.write('k', bytes(100, 2));
        await nextSession();
        final got = <int>[];
        await expectLater(
          backend.readStream('k').forEach(got.addAll),
          throwsA(isA<CorruptedFileError>()),
        );
        expect(got, bytes(100, 2));
        expect(await backend.head('k'), isNull);
      },
    );

    test(
      'a read in a backend that never wrote or looked up the key is checked against the record',
      () async {
        await backend.write('k', bytes(100, 1));
        await data.inner.write('k', bytes(100, 2));
        final fresh = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: metadata,
          now: () => clock,
        );
        addTearDown(fresh.dispose);
        await expectLater(fresh.read('k'), throwsA(isA<CorruptedFileError>()));
        expect(await fresh.head('k'), isNull);
      },
    );

    test(
      'an object is checked at its first whole read of a session, and not again: damage after it is found at the next session',
      () async {
        await backend.write('k', bytes(100, 1));
        await nextSession();
        expect(await backend.read('k'), bytes(100, 1));
        await data.inner.write('k', bytes(100, 2));
        // Checked already in this session: read as it is.
        expect(await backend.read('k'), bytes(100, 2));
        await nextSession();
        await expectLater(
          backend.read('k'),
          throwsA(isA<CorruptedFileError>()),
        );
      },
    );

    test(
      'a write elsewhere, seen by a lookup, makes the next read check again',
      () async {
        await backend.write('k', bytes(100, 1));
        expect(await backend.read('k'), bytes(100, 1));
        final other = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: metadata,
          now: () => clock,
        );
        addTearDown(other.dispose);
        await other.write('k', bytes(100, 2));
        expect(await backend.head('k'), isNotNull);
        await data.inner.write('k', bytes(100, 3));
        await expectLater(
          backend.read('k'),
          throwsA(isA<CorruptedFileError>()),
        );
      },
    );

    test('with checkEveryRead, every whole read is checked', () async {
      await nextSession(checkEveryRead: true);
      await backend.write('k', bytes(100, 1));
      expect(await backend.read('k'), bytes(100, 1));
      await data.inner.write('k', bytes(100, 2));
      await expectLater(backend.read('k'), throwsA(isA<CorruptedFileError>()));
    });

    test('a copy of a damaged object fails, and copies nothing', () async {
      await backend.write('a', bytes(100, 1));
      await data.inner.write('a', bytes(100, 2));
      await nextSession();
      await expectLater(
        backend.copy('a', 'b'),
        throwsA(isA<CorruptedFileError>()),
      );
      expect(await backend.head('a'), isNull);
      expect(await backend.head('b'), isNull);
      expect(await data.listStaged(), isEmpty);
      await backend.flush();
      await expectInSync(data, metadata);
    });

    test(
      'an import is not summed, so a read of it is not checked',
      () async {
        await backend.importFile('k', await outside!.create(bytes(100, 1)));
        expect((await metadata.entry('files', 'k'))!.checksum, isNull);
        await data.inner.write('k', bytes(100, 2));
        await nextSession();
        expect(await backend.read('k'), bytes(100, 2));
      },
      skip: outside == null ? 'a browser has no paths to import' : false,
    );

    group('an import given its CRC-32', () {
      WriteOptions given(Uint8List content) =>
          WriteOptions(metadata: {crc32MetadataKey: '${Checksum.of(content)}'});
      final skip = outside == null ? 'a browser has no paths to import' : false;

      test(
        'keeps it in the record, and the first whole read of the session checks it',
        () async {
          final content = bytes(100, 1);
          await backend.importFile(
            'k',
            await outside!.create(content),
            options: given(content),
          );
          expect(
            (await metadata.entry('files', 'k'))!.checksum,
            Checksum.of(content),
          );

          expect(await backend.read('k'), content);
        },
        skip: skip,
      );

      test(
        'a file that is not the bytes it was given the sum of fails that first read, in the '
        'session of the import, and its object goes',
        () async {
          // The backend did not sum these bytes, so nothing about them is taken on trust.
          final content = bytes(100, 1);
          await backend.importFile(
            'k',
            await outside!.create(content),
            options: given(content),
          );
          await data.inner.write('k', bytes(100, 2));

          await expectLater(
            backend.read('k'),
            throwsA(isA<CorruptedFileError>()),
          );
          expect(await backend.head('k'), isNull);
          expect(await data.exists('k'), isFalse);
          expect(lost, ['k']);
          expect(await metadata.totalBytes(partition: 'files'), 0);
        },
        skip: skip,
      );

      test(
        'a moved-in file is checked the same way, in a later session',
        () async {
          final content = bytes(100, 1);
          await backend.importFile(
            'k',
            await outside!.create(content),
            move: true,
            options: given(content),
          );
          await data.inner.write('k', Uint8List.sublistView(content, 0, 60));
          await nextSession();

          await expectLater(
            backend.read('k').then((_) {}),
            throwsA(isA<CorruptedFileError>()),
          );
        },
        skip: skip,
      );

      test(
        'is never kept as metadata: not after an import, a write, a copy, an update or a patch',
        () async {
          final content = bytes(100, 1);
          final key = {crc32MetadataKey: '${Checksum.of(content)}', 'a': '1'};
          await backend.importFile(
            'imported',
            await outside!.create(content),
            options: WriteOptions(metadata: key),
          );
          await backend.write('written', content, WriteOptions(metadata: key));
          await backend.copy('imported', 'copied');
          await backend.updateMetadata('written', metadata: key);
          await backend.patchMetadata('copied', {
            crc32MetadataKey: '7',
            'b': '2',
          });

          for (final k in ['imported', 'written', 'copied']) {
            expect(
              (await backend.head(k))!.metadata.containsKey(crc32MetadataKey),
              isFalse,
              reason: k,
            );
          }
          expect((await backend.head('imported'))!.metadata['a'], '1');
        },
        skip: skip,
      );

      test(
        'is not what a write or a copy keeps: they sum their own bytes',
        () async {
          final content = bytes(100, 1);
          await backend.write(
            'w',
            content,
            WriteOptions(metadata: {crc32MetadataKey: '1'}),
          );
          await backend.importFile(
            'i',
            await outside!.create(content),
            options: given(content),
          );
          await backend.copy('i', 'c');

          for (final k in ['w', 'c']) {
            expect(
              (await metadata.entry('files', k))!.checksum,
              Checksum.of(content),
              reason: k,
            );
          }
        },
        skip: skip,
      );

      test(
        'that is not a CRC-32 is refused before anything is staged',
        () async {
          final path = await outside!.create(bytes(10, 1));
          for (final bad in ['x', '-1', '4294967296', '1.5', '']) {
            await expectLater(
              backend.importFile(
                'k',
                path,
                options: WriteOptions(metadata: {crc32MetadataKey: bad}),
              ),
              throwsArgumentError,
              reason: '"$bad"',
            );
          }
          expect(await backend.head('k'), isNull);
          expect(await data.listStaged(), isEmpty);
          expect(
            await outside.exists(path),
            isTrue,
            reason: 'the file was not touched',
          );
        },
        skip: skip,
      );
    });

    test(
      'a read that disagrees with a checksum another tab has replaced is not taken for damage',
      () async {
        // Edge case E36: this backend has looked the key up, and knows its checksum;
        // another tab then writes the key, and what this one knows is stale.
        await backend.write('k', bytes(100, 1));
        await nextSession();
        expect(await backend.head('k'), isNotNull);
        final other = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: metadata,
          now: () => clock,
        );
        addTearDown(other.dispose);
        await other.write('k', bytes(100, 2));
        expect(await backend.read('k'), bytes(100, 2));
        expect(lost, isEmpty);
        expect((await backend.head('k'))!.size, 100);
      },
    );

    test(
      "a read while another tab's rename is on its way is not taken for damage",
      () async {
        // Edge case E36: the other tab has committed its record (with its checksum)
        // and not yet renamed its bytes, so the previous bytes are at the key under the
        // new record. A backend that knows no checksum for the key reads it then.
        await backend.write('k', bytes(100, 1));
        final slow = FaultyDataStore(data);
        final other = await ComposedBackend.open(
          partition: 'files',
          data: slow,
          metadata: metadata,
          now: () => clock,
        );
        addTearDown(other.dispose);
        slow.holdPromote = Completer<void>();
        final write = other.write('k', bytes(100, 2));
        while ((await metadata.entry('files', 'k'))!.checksum !=
            Checksum.of(bytes(100, 2))) {
          await Future<void>.delayed(const Duration(milliseconds: 1));
        }
        // A tab of its own: it leaves alone what another tab owes for less than a
        // minute, instead of finishing it at its open.
        final reader = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: metadata,
          staleAfter: const Duration(minutes: 1),
          now: () => clock,
        );
        addTearDown(reader.dispose);
        expect(await reader.read('k'), bytes(100, 1));
        expect(lost, isEmpty);
        slow.holdPromote!.complete();
        await write;
        expect(await backend.read('k'), bytes(100, 2));
        expect((await backend.head('k'))!.size, 100);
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
        keys(await backend.candidates('', order: EvictionOrder.oldestWritten)),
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
        expect(left, isNot(contains('k1')), reason: 'k1 was used longest ago');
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
}
