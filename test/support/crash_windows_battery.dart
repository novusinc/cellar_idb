import 'dart:async';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_shim/idb_shim.dart';
import 'package:test/test.dart';

import 'backend_battery.dart' show OutsideFiles;
import 'engines.dart';
import 'faulty_data_store.dart';
import 'in_sync.dart';

Uint8List bytes(int n, [int seed = 0]) =>
    Uint8List.fromList(List.generate(n, (i) => (i + seed) & 0xff));

/// A store whose commit of a staged object can be made to fail, as a full or broken
/// database does.
class FailingCommits extends IdbFileMetadataStore {
  FailingCommits(super.database);

  bool fail = false;

  @override
  Future<int> commitStaged(
    String partition,
    ObjectInfo info, {
    required String staged,
    int? checksum,
  }) {
    if (fail) throw StateError('the database is unwell');
    return super.commitStaged(
      partition,
      info,
      staged: staged,
      checksum: checksum,
    );
  }
}

/// Every place a process can die between a file and its record, made to happen, and
/// what the next open finds and does. "Dies" here is a data store that throws at the
/// chosen step and at everything after it; the next "process" is a new backend over
/// the same folder and the same database.
/// Storage for one test: what each "process" opens as its data store, all over the
/// same bytes, and what to call when the test is over.
typedef NewDataSpace =
    Future<(DataStore Function() open, Future<void> Function() drop)>
    Function();

/// The crash windows, over [engine]'s database and the storage [newSpace] makes: files
/// on the VM, OPFS in a browser. The test of a file moved in runs only with [outside].
void runCrashWindowsBattery(
  Engine engine, {
  required NewDataSpace newSpace,
  OutsideFiles? outside,
}) {
  {
    late IdbFactory factory;
    late Future<void> Function() cleanUp;
    late DataStore Function() openData;
    late Future<void> Function() dropData;
    late FailingCommits metadata;
    late FaultyDataStore faulty;
    late ComposedBackend dying;

    setUp(() async {
      (factory, cleanUp) = await engine.create();
      (openData, dropData) = await newSpace();
      metadata = FailingCommits(
        await factory.open(
          'meta.db',
          version: IdbFileMetadataStore.schemaVersion,
          onUpgradeNeeded: IdbFileMetadataStore.createSchema,
        ),
      );
      faulty = FaultyDataStore(openData());
      dying = await ComposedBackend.open(
        partition: 'files',
        data: faulty,
        metadata: metadata,
      );
    });

    tearDown(() async {
      await metadata.close();
      await cleanUp();
      await dropData();
    });

    /// The files as the next process finds them.
    DataStore disk() => openData();

    /// The next process: it opens, which finishes what the dead one left.
    Future<ComposedBackend> reopen() => ComposedBackend.open(
      partition: 'files',
      data: disk(),
      metadata: metadata,
    );

    test(
      'killed after the bytes are staged, before the record: the bytes are discarded',
      () async {
        // The bytes arrive; the process dies before any record names them.
        await faulty.stageBytes(bytes(10));
        expect(await disk().listStaged(), hasLength(1));

        final next = await reopen();

        expect(await next.exists('k'), isFalse);
        expect(await disk().list(''), isEmpty);
        await next.dispose();
        await expectInSync(disk(), metadata);
      },
    );

    test(
      'killed after the record, before the bytes are in place (a new key): they are put there',
      () async {
        faulty.dieOnPromote = true;
        await expectLater(
          dying.write('k', bytes(10, 1)),
          throwsA(isA<Killed>()),
        );

        // What the dead process left: a record, no file at the key, the bytes staged, a note.
        expect((await metadata.get('files', 'k'))!.size, 10);
        expect(await disk().exists('k'), isFalse);
        expect(await disk().listStaged(), hasLength(1));
        expect(await metadata.owedOperations('files'), hasLength(1));

        final next = await reopen();

        expect(await next.read('k'), bytes(10, 1));
        await next.dispose();
        await expectInSync(disk(), metadata);
      },
    );

    test(
      'killed in the middle of an overwrite: the record and the bytes are the new ones',
      () async {
        await dying.write('k', bytes(10, 1));
        await dying.flush();
        faulty.dieOnPromote = true;
        await expectLater(
          dying.write('k', bytes(20, 2)),
          throwsA(isA<Killed>()),
        );

        // The record is the new object's, the bytes at the key still the old one's.
        expect((await metadata.get('files', 'k'))!.size, 20);
        expect(await disk().read('k'), bytes(10, 1));

        final next = await reopen();

        expect(await next.read('k'), bytes(20, 2));
        await next.dispose();
        await expectInSync(disk(), metadata);
      },
    );

    test(
      'killed after a record is removed, before its file is: the file is removed',
      () async {
        await dying.write('k', bytes(10));
        await dying.flush();
        faulty.dieOnDelete = true;
        await expectLater(dying.delete('k'), throwsA(isA<Killed>()));

        expect(await metadata.get('files', 'k'), isNull);
        expect(await disk().exists('k'), isTrue);

        final next = await reopen();

        expect(await disk().exists('k'), isFalse);
        await next.dispose();
        await expectInSync(disk(), metadata);
      },
    );

    test(
      'killed in the middle of a prefix delete: what was under it goes, the rest stays',
      () async {
        await dying.write('a/1', bytes(1));
        await dying.write('a/2', bytes(2));
        await dying.write('b/1', bytes(4));
        await dying.flush();
        faulty.dieOnDeletePrefix = true;
        await expectLater(dying.deletePrefix('a/'), throwsA(isA<Killed>()));

        expect(await disk().list('a/'), hasLength(2));

        final next = await reopen();

        expect((await disk().list('')).map((e) => e.key), ['b/1']);
        expect(await next.read('b/1'), bytes(4));
        await next.dispose();
        await expectInSync(disk(), metadata);
      },
    );

    test(
      'killed after the bytes are in place, before the note is cleared: doing it again changes nothing',
      () async {
        await dying.write('k', bytes(10, 1));
        // The note is cleared a moment later; the process dies first.
        faulty.dead = true;
        expect(await metadata.owedOperations('files'), hasLength(1));

        final next = await reopen();

        expect(await next.read('k'), bytes(10, 1));
        await next.dispose();
        await expectInSync(disk(), metadata);
      },
    );

    test(
      'notes left for a key that was deleted and written again do not undo the last write',
      () async {
        // Three operations on one key, none of their notes cleared yet: an ordered log
        // replayed here would delete what the last write put there.
        await dying.write('k', bytes(10, 1));
        await dying.delete('k');
        await dying.write('k', bytes(30, 3));
        faulty.dead = true;
        expect(await metadata.owedOperations('files'), hasLength(3));

        final next = await reopen();

        expect(await next.read('k'), bytes(30, 3));
        await next.dispose();
        await expectInSync(disk(), metadata);
      },
    );

    test(
      'a read of a key waits for the file operation owed for it, and sees the new bytes',
      () async {
        await dying.write('k', bytes(10, 1));
        await dying.flush();
        final hold = faulty.holdPromote = Completer<void>();

        // The record is committed and the new bytes are staged; the rename is held.
        final write = dying.write('k', bytes(20, 2));
        while ((await metadata.get('files', 'k'))!.size != 20) {
          await Future<void>.delayed(const Duration(milliseconds: 1));
        }
        var read = false;
        final reading = dying.read('k').then((b) {
          read = true;
          return b;
        });
        await Future<void>.delayed(const Duration(milliseconds: 100));
        expect(read, isFalse, reason: 'it waits: the key holds the old bytes');

        hold.complete();
        await write;
        expect(await reading, bytes(20, 2));
      },
    );

    test(
      'a power cut that undid a rename after its note was cleared: the staged bytes are put in place, not thrown away',
      () async {
        // What such a power cut leaves: the record names the new bytes, the note is
        // gone, the bytes are back in the staged folder and the key holds the old ones.
        await dying.write('k', bytes(10, 1));
        await dying.write('other', bytes(5, 5));
        await dying.flush();
        final staged = await faulty.stageBytes(bytes(20, 2));
        final note = await metadata.commitStaged(
          'files',
          ObjectInfo(key: 'k', size: 20, lastModified: staged.modified),
          staged: staged.id,
        );
        await metadata.clearOperations([note]);
        faulty.dead = true;
        expect(await disk().read('k'), bytes(10, 1));
        expect(await metadata.owedOperations('files'), isEmpty);

        final next = await reopen();

        expect(await next.read('k'), bytes(20, 2));
        expect(await next.read('other'), bytes(5, 5));
        await next.dispose();
        await expectInSync(disk(), metadata);
      },
    );

    test('an open with nothing left to finish changes nothing', () async {
      await dying.write('a', bytes(10, 1));
      await dying.write('b', bytes(20, 2));
      await dying.dispose();

      final next = await reopen();

      expect(await next.read('a'), bytes(10, 1));
      expect(await next.read('b'), bytes(20, 2));
      await next.dispose();
      await expectInSync(disk(), metadata);
    });

    test('a record that cannot be committed leaves no bytes behind', () async {
      await dying.write('k', bytes(10, 1));
      metadata.fail = true;
      await expectLater(dying.write('k', bytes(20, 2)), throwsStateError);
      metadata.fail = false;

      expect(await dying.read('k'), bytes(10, 1));
      await dying.dispose();
      await expectInSync(disk(), metadata);
    });

    test(
      'a file moved in is given back when its record cannot be committed',
      () async {
        final source = await outside!.create(bytes(64, 9));
        metadata.fail = true;

        await expectLater(
          dying.importFile('k', source, move: true),
          throwsStateError,
        );

        expect(
          await outside.read(source),
          bytes(64, 9),
          reason: 'it is the only copy',
        );
        expect(await dying.exists('k'), isFalse);
        await dying.dispose();
        await expectInSync(disk(), metadata);
      },
      skip: outside == null
          ? 'a browser has no paths to move a file from'
          : false,
    );

    test('a promotion that fails is done again by the next read', () async {
      faulty.dieOnPromote = true;
      await expectLater(dying.write('k', bytes(10, 1)), throwsA(isA<Killed>()));
      // The disk recovers.
      faulty
        ..dead = false
        ..dieOnPromote = false;

      expect(await dying.read('k'), bytes(10, 1));
      await dying.dispose();
      await expectInSync(disk(), metadata);
    });

    test(
      'where another tab may be writing, an open leaves what is new alone',
      () async {
        // Bytes another tab staged a moment ago, and a note it wrote a moment ago.
        final other = await faulty.stageBytes(bytes(10));
        faulty.dieOnPromote = true;
        await expectLater(dying.write('k', bytes(5)), throwsA(isA<Killed>()));

        final next = await ComposedBackend.open(
          partition: 'files',
          data: disk(),
          metadata: metadata,
          staleAfter: const Duration(minutes: 1),
        );

        expect(await disk().isStaged(other.id), isTrue);
        expect(await metadata.owedOperations('files'), hasLength(1));
        await next.dispose();
      },
    );
  }
}
