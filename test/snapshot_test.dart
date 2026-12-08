import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;
import 'package:test/test.dart';

Uint8List bytes(int n) => Uint8List.fromList(List.filled(n, 7));

void main() {
  late Directory dir;
  late Directory dataDir;
  late String path;
  late FsShimDataStore data;
  // An hour after the files of a test are written, so that none is "in progress".
  late DateTime clock;
  final errors = <Object>[];
  final backends = <ComposedBackend>[];
  final stores = <IdbFileMetadataStore>[];

  setUpAll(sqfliteFfiInit);

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('cellar_idb_snap_');
    dataDir = Directory('${dir.path}/data')..createSync();
    path = '${dir.path}/meta/meta.db';
    Directory('${dir.path}/meta').createSync();
    data = FsShimDataStore(dataDir.path);
    clock = DateTime.now().add(const Duration(hours: 1));
    errors.clear();
    backends.clear();
    stores.clear();
  });

  tearDown(() async {
    for (final backend in backends) {
      await backend.dispose();
    }
    for (final store in stores) {
      try {
        await store.close();
      } catch (_) {
        // Closed by its test.
      }
    }
    await dir.delete(recursive: true);
  });

  Future<OpenedMetadata> open() async {
    final opened = await openSqliteMetadataStore(
      factory: databaseFactoryFfi,
      directory: dir.path,
      name: 'meta.db',
      now: () => clock,
      useWindow: Duration.zero,
      onError: (error, _) => errors.add(error),
    );
    stores.add(opened.store);
    return opened;
  }

  /// The backend of the one partition, which repairs it if the database is new.
  Future<ComposedBackend> backendOver(OpenedMetadata opened) async {
    final backend = await ComposedBackend.open(
      partition: 'files',
      data: data,
      metadata: opened.store,
      now: () => clock,
      repairPause: Duration.zero,
    );
    backends.add(backend);
    return backend;
  }

  /// A store in use: its partition's repair (of nothing) is done.
  Future<(OpenedMetadata, ComposedBackend)> inUse() async {
    final opened = await open();
    final backend = await backendOver(opened);
    await backend.repaired;
    return (opened, backend);
  }

  group('writing and reading a snapshot', () {
    test('every record comes back, with what the bytes do not say', () async {
      final (opened, backend) = await inUse();
      await backend.write(
        'a',
        bytes(10),
        const WriteOptions(contentType: 'image/png', metadata: {'k': 'v'}),
      );
      await backend.read('a');
      await Future<void>.delayed(const Duration(milliseconds: 50));
      await opened.snapshotter.writeNow();
      final snapshot = (await opened.snapshotter.read())!;
      final record = snapshot.recordOf('files', 'a')!;
      expect(record.size, 10);
      expect(record.contentType, 'image/png');
      expect(record.metadata, {'k': 'v'});
      expect(record.accessCount, 1);
      expect(record.lastAccessed, isNotNull);
      expect(snapshot.recordOf('files', 'nope'), isNull);
      expect(snapshot.recordOf('other', 'a'), isNull);
      await backend.dispose();
      await opened.store.close();
    });

    test('a large store is written in pages and read back whole', () async {
      final (opened, backend) = await inUse();
      for (var i = 0; i < 2500; i++) {
        await opened.store.commit(
          'files',
          ObjectInfo(
            key: 'k$i',
            size: i,
            lastModified: DateTime.utc(2026),
            metadata: {'n': '$i'},
          ),
        );
      }
      await opened.snapshotter.writeNow();
      final snapshot = (await opened.snapshotter.read())!;
      for (final i in [0, 999, 1000, 1001, 2499]) {
        expect(snapshot.recordOf('files', 'k$i')!.metadata, {'n': '$i'});
      }
      await backend.dispose();
      await opened.store.close();
    });

    test(
      'maybeWrite writes the first, and then no more often than the interval',
      () async {
        final (opened, backend) = await inUse();
        expect(await opened.snapshotter.maybeWrite(), isTrue);
        clock = clock.add(const Duration(minutes: 30));
        expect(await opened.snapshotter.maybeWrite(), isFalse);
        clock = clock.add(const Duration(minutes: 31));
        expect(await opened.snapshotter.maybeWrite(), isTrue);
        await backend.dispose();
        await opened.store.close();
      },
    );

    test(
      'two writes at once run one after the other and leave one file',
      () async {
        final (opened, backend) = await inUse();
        await Future.wait([
          opened.snapshotter.writeNow(),
          opened.snapshotter.writeNow(),
          opened.snapshotter.writeNow(),
        ]);
        final left = Directory('${dir.path}/meta')
            .listSync()
            .whereType<File>()
            .where((f) => f.path.contains('.snapshot.gz'));
        expect(left, hasLength(1));
        await backend.dispose();
        await opened.store.close();
      },
    );
  });

  group('a snapshot that goes wrong', () {
    test(
      'a write that fails leaves the previous snapshot whole and no temp file',
      () async {
        final (opened, backend) = await inUse();
        await backend.write(
          'a',
          bytes(1),
          const WriteOptions(contentType: 'a/b'),
        );
        await opened.snapshotter.writeNow();
        final before = File('$path.snapshot.gz').readAsBytesSync();
        await backend.dispose();
        await opened.store.close();
        await expectLater(opened.snapshotter.writeNow(), throwsA(anything));
        expect(File('$path.snapshot.gz').readAsBytesSync(), before);
        expect(dir.listSync().where((e) => e.path.contains('.tmp-')), isEmpty);
      },
    );

    test(
      'a temp file left by a killed write is not read as the snapshot',
      () async {
        final (opened, backend) = await inUse();
        File('$path.snapshot.gz.tmp-123').writeAsBytesSync([1, 2, 3]);
        expect(await opened.snapshotter.read(), isNull, reason: 'none yet');
        await opened.snapshotter.writeNow();
        expect(await opened.snapshotter.read(), isNotNull);
        await backend.dispose();
        await opened.store.close();
      },
    );

    test(
      'a snapshot that cannot be read is no snapshot, and says so',
      () async {
        final opened = await open();
        File('$path.snapshot.gz').writeAsBytesSync([1, 2, 3, 4]);
        expect(await opened.snapshotter.read(), isNull);
        expect(errors, isNotEmpty);
        await opened.store.close();
      },
    );
  });

  group('losing the database', () {
    /// A cache in use, with two objects and a snapshot of them; then closed.
    Future<void> useAndClose() async {
      final (opened, backend) = await inUse();
      await backend.write(
        'doc',
        bytes(100),
        const WriteOptions(
          contentType: 'application/pdf',
          metadata: {'fileId': 'f1'},
        ),
      );
      await backend.write(
        'img',
        bytes(50),
        const WriteOptions(contentType: 'image/png'),
      );
      for (var i = 0; i < 3; i++) {
        await backend.read('doc');
        clock = clock.add(const Duration(minutes: 2));
        await Future<void>.delayed(const Duration(milliseconds: 30));
      }
      await opened.snapshotter.writeNow();
      await backend.dispose();
      await opened.store.close();
    }

    Future<void> expectRestored(OpenedMetadata opened) async {
      expect(opened.isNew, isTrue);
      final backend = await backendOver(opened);
      final report = (await backend.repaired)!;
      expect(report.added, 2);
      expect(report.restored, 2);
      final doc = (await backend.head('doc'))!;
      expect(doc.contentType, 'application/pdf');
      expect(doc.metadata['fileId'], 'f1');
      expect(doc.metadata['cellar.accessCount'], isNotNull);
      expect((await backend.head('img'))!.contentType, 'image/png');
      expect(await backend.bytesUnder(''), 150);
    }

    test(
      'a deleted database is repaired from the bytes and the snapshot',
      () async {
        await useAndClose();
        File(path).deleteSync();
        final opened = await open();
        await expectRestored(opened);
      },
    );

    test(
      'a corrupted database is set aside, and repaired the same way',
      () async {
        await useAndClose();
        File(path).writeAsBytesSync(List.filled(4096, 0x41));
        final opened = await open();
        expect(
          opened.events.map((e) => e.kind),
          contains(MetadataOpenEventKind.quarantinedNotADatabase),
        );
        await expectRestored(opened);
      },
    );

    test(
      'an object looked up before the repair reaches it has what the snapshot kept of it',
      () async {
        await useAndClose();
        File(path).deleteSync();
        final opened = await open();
        final backend = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: opened.store,
          now: () => clock,
        );
        backends.add(backend);
        final doc = (await backend.head('doc'))!;
        expect(doc.contentType, 'application/pdf');
        expect(doc.metadata['fileId'], 'f1');
      },
    );

    test(
      'with no snapshot a repair still finds every file, without what the bytes do not say',
      () async {
        await useAndClose();
        File(path).deleteSync();
        File('$path.snapshot.gz').deleteSync();
        final opened = await open();
        final backend = await backendOver(opened);
        final report = (await backend.repaired)!;
        expect(report.added, 2);
        expect(report.restored, 0);
        expect((await backend.head('doc'))!.contentType, isNull);
      },
    );

    test(
      'a file that changed since the snapshot is not given the old one\'s record',
      () async {
        await useAndClose();
        await data.write('doc', bytes(7));
        File(path).deleteSync();
        final opened = await open();
        final backend = await backendOver(opened);
        final report = (await backend.repaired)!;
        expect(report.restored, 1, reason: 'only img is the same');
        expect((await backend.head('doc'))!.contentType, isNull);
      },
    );

    test(
      'the new database does not replace the snapshot before its records are back',
      () async {
        await useAndClose();
        final good = File('$path.snapshot.gz').readAsBytesSync();
        File(path).deleteSync();
        final opened = await open();

        // Nothing is repaired yet: no backend has opened.
        expect(await opened.snapshotter.maybeWrite(), isFalse);
        await expectLater(opened.snapshotter.writeNow(), throwsStateError);
        expect(File('$path.snapshot.gz').readAsBytesSync(), good);

        // A repair that is begun and not finished holds it too.
        await opened.store.repair(
          'files',
          Stream.fromIterable(
            await data.list('')
              ..sort((a, b) => a.key.compareTo(b.key)),
          ),
          pageSize: 1,
          stop: () => true,
        );
        expect((await opened.store.repairState('files')).done, isFalse);
        expect(await opened.snapshotter.maybeWrite(), isFalse);
        expect(File('$path.snapshot.gz').readAsBytesSync(), good);

        // Once the partition is repaired, snapshots are written again.
        final backend = await backendOver(opened);
        await backend.repaired;
        expect((await opened.store.repairState('files')).done, isTrue);
        await opened.snapshotter.writeNow();
        final snapshot = (await opened.snapshotter.read())!;
        expect(
          snapshot.recordOf('files', 'doc')!.contentType,
          'application/pdf',
        );
      },
    );
  });
}
