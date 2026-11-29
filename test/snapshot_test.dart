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
  late FileDataStore data;
  // An hour after the files of a test are written, so that none is "in progress".
  late DateTime clock;
  final errors = <Object>[];

  setUpAll(sqfliteFfiInit);

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('cellar_idb_snap_');
    dataDir = Directory('${dir.path}/data')..createSync();
    path = '${dir.path}/meta.db';
    data = FileDataStore(dataDir.path);
    clock = DateTime.now().add(const Duration(hours: 1));
    errors.clear();
  });

  tearDown(() => dir.delete(recursive: true));

  Future<OpenedMetadata> open() => openSqliteMetadataStore(
    factory: databaseFactoryFfi,
    directory: dir.path,
    name: 'meta.db',
    now: () => clock,
    useWindow: Duration.zero,
    onError: (error, _) => errors.add(error),
  );

  Future<ComposedBackend> backendOver(OpenedMetadata opened) =>
      ComposedBackend.open(
        partition: 'files',
        data: data,
        metadata: opened.store,
        now: () => clock,
      );

  Stream<DataEntry> listing() =>
      Stream.fromFuture(data.list('')).expand((entries) => entries);

  group('writing and reading a snapshot', () {
    test('every record comes back, with what the bytes do not say', () async {
      final opened = await open();
      final backend = await backendOver(opened);
      await backend.write(
        'a',
        bytes(10),
        const WriteOptions(contentType: 'image/png', metadata: {'k': 'v'}),
      );
      await backend.read('a');
      await Future<void>.delayed(const Duration(milliseconds: 50));
      await opened.rebuild({'files': listing});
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
      await opened.store.close();
    });

    test('a large store is written in pages and read back whole', () async {
      final opened = await open();
      await opened.rebuild({'files': () => const Stream.empty()});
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
      await opened.store.close();
    });

    test(
      'maybeWrite writes the first, and then no more often than the interval',
      () async {
        final opened = await open();
        await opened.rebuild({'files': () => const Stream.empty()});
        expect(await opened.snapshotter.maybeWrite(), isTrue);
        clock = clock.add(const Duration(minutes: 30));
        expect(await opened.snapshotter.maybeWrite(), isFalse);
        clock = clock.add(const Duration(minutes: 31));
        expect(await opened.snapshotter.maybeWrite(), isTrue);
        await opened.store.close();
      },
    );

    test(
      'two writes at once run one after the other and leave one file',
      () async {
        final opened = await open();
        await opened.rebuild({'files': () => const Stream.empty()});
        await Future.wait([
          opened.snapshotter.writeNow(),
          opened.snapshotter.writeNow(),
          opened.snapshotter.writeNow(),
        ]);
        final left = dir.listSync().whereType<File>().where(
          (f) => f.path.contains('.snapshot.gz'),
        );
        expect(left, hasLength(1));
        await opened.store.close();
      },
    );
  });

  group('a snapshot that goes wrong', () {
    test(
      'a write that fails leaves the previous snapshot whole and no temp file',
      () async {
        final opened = await open();
        await opened.store.commit(
          'files',
          ObjectInfo(
            key: 'a',
            size: 1,
            lastModified: DateTime.utc(2026),
            contentType: 'a/b',
          ),
        );
        await opened.rebuild({'files': () => const Stream.empty()});
        await opened.snapshotter.writeNow();
        final before = File('$path.snapshot.gz').readAsBytesSync();
        await opened.store.close();
        await expectLater(opened.snapshotter.writeNow(), throwsA(anything));
        expect(File('$path.snapshot.gz').readAsBytesSync(), before);
        expect(dir.listSync().where((e) => e.path.contains('.tmp-')), isEmpty);
      },
    );

    test(
      'a temp file left by a killed write is not read as the snapshot',
      () async {
        final opened = await open();
        await opened.rebuild({'files': () => const Stream.empty()});
        File('$path.snapshot.gz.tmp-123').writeAsBytesSync([1, 2, 3]);
        expect(await opened.snapshotter.read(), isNull, reason: 'none yet');
        await opened.snapshotter.writeNow();
        expect(await opened.snapshotter.read(), isNotNull);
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
    Future<void> fill(OpenedMetadata opened) async {
      final backend = await backendOver(opened);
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
      await opened.rebuild({'files': listing});
      await opened.snapshotter.writeNow();
    }

    Future<void> expectRestored(OpenedMetadata opened) async {
      expect(opened.needsRebuild, isTrue);
      final reports = await opened.rebuild({'files': listing});
      expect(reports['files']!.added, 2);
      expect(reports['files']!.restored, 2);
      final backend = await backendOver(opened);
      final doc = (await backend.head('doc'))!;
      expect(doc.contentType, 'application/pdf');
      expect(doc.metadata['fileId'], 'f1');
      expect(doc.metadata['cellar.accessCount'], isNotNull);
      expect((await backend.head('img'))!.contentType, 'image/png');
      expect(await backend.bytesUnder(''), 150);
    }

    test(
      'a deleted database is rebuilt from the bytes and the snapshot',
      () async {
        var opened = await open();
        await fill(opened);
        await opened.store.close();
        File(path).deleteSync();
        opened = await open();
        await expectRestored(opened);
        await opened.store.close();
      },
    );

    test(
      'a corrupted database is set aside, and rebuilt the same way',
      () async {
        var opened = await open();
        await fill(opened);
        await opened.store.close();
        File(path).writeAsBytesSync(List.filled(4096, 0x41));
        opened = await open();
        expect(
          opened.events.map((e) => e.kind),
          contains(MetadataOpenEventKind.quarantinedNotADatabase),
        );
        await expectRestored(opened);
        await opened.store.close();
      },
    );

    test(
      'with no snapshot a rebuild still finds every file, without what the bytes do not say',
      () async {
        var opened = await open();
        await fill(opened);
        await opened.store.close();
        File(path).deleteSync();
        File('$path.snapshot.gz').deleteSync();
        opened = await open();
        final reports = await opened.rebuild({'files': listing});
        expect(reports['files']!.added, 2);
        expect(reports['files']!.restored, 0);
        expect(
          (await (await backendOver(opened)).head('doc'))!.contentType,
          isNull,
        );
        await opened.store.close();
      },
    );

    test(
      'a file that changed since the snapshot is not given the old one\'s record',
      () async {
        var opened = await open();
        await fill(opened);
        await opened.store.close();
        await data.write('doc', bytes(7));
        File(path).deleteSync();
        opened = await open();
        final reports = await opened.rebuild({'files': listing});
        expect(reports['files']!.restored, 1, reason: 'only img is the same');
        expect(
          (await (await backendOver(opened)).head('doc'))!.contentType,
          isNull,
        );
        await opened.store.close();
      },
    );

    test(
      'the empty new database does not replace the snapshot before the rebuild',
      () async {
        var opened = await open();
        await fill(opened);
        await opened.store.close();
        final good = File('$path.snapshot.gz').readAsBytesSync();
        File(path).deleteSync();
        opened = await open();
        expect(await opened.snapshotter.maybeWrite(), isFalse);
        expect(() => opened.snapshotter.writeNow(), throwsStateError);
        expect(File('$path.snapshot.gz').readAsBytesSync(), good);
        await opened.rebuild({'files': listing});
        expect(opened.snapshotter.paused, isFalse);
        await opened.store.close();
      },
    );
  });
}
