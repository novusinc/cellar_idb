/// The database's folder is backed up when any partition on it is, since those objects
/// need their records, and left out when every one is, unless the opener is told.
@TestOn('vm')
library;

import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;
import 'package:test/test.dart';

void main() {
  late Directory root;
  late List<(String, bool)> marks;
  final backends = <ComposedBackend>[];
  final databases = <OpenedMetadata>[];

  String folder() => '${root.path}/cellar_metadata';

  setUpAll(sqfliteFfiInit);

  setUp(() async {
    root = await Directory.current.createTemp('.cellar_idb_backup_test_');
    marks = [];
  });

  Future<void> closeAll() async {
    for (final backend in backends) {
      await backend.dispose();
    }
    for (final database in databases) {
      await database.store.close();
    }
    backends.clear();
    databases.clear();
  }

  tearDown(() async {
    await closeAll();
    await root.delete(recursive: true);
  });

  /// A database whose marks are noted, so that the tests say the same on every system.
  Future<OpenedMetadata> database({bool? osBackup}) async {
    final database = await openSqliteMetadataStore(
      factory: databaseFactoryFfi,
      directory: root.path,
      osBackup: osBackup,
      markBackup: (directory, {required excluded}) async {
        marks.add((directory, excluded));
      },
    );
    databases.add(database);
    return database;
  }

  Future<ComposedBackend> partition(
    OpenedMetadata database,
    String name, {
    required bool backedUp,
  }) async {
    final backend = await ComposedBackend.open(
      partition: name,
      data: FileDataStore('${root.path}/data/$name', osBackup: backedUp),
      metadata: database.store,
      checkOnOpen: false,
    );
    backends.add(backend);
    return backend;
  }

  test('the files of the database are in a folder of its own', () async {
    final metadata = await database();
    await partition(metadata, 'a', backedUp: false);
    await metadata.snapshotter.maybeWrite();

    final beside = root.listSync().whereType<File>();

    expect(beside, isEmpty);
    expect(File('${folder()}/cellar_metadata.db').existsSync(), isTrue);
    expect(marks, [(folder(), true)]);
  });

  test('is left out of backups when every partition is', () async {
    final metadata = await database();

    await partition(metadata, 'a', backedUp: false);
    await partition(metadata, 'b', backedUp: false);

    expect(marks, [(folder(), true)]);
  });

  test('is let back in by a backed-up partition that opens later', () async {
    final metadata = await database();

    await partition(metadata, 'cache', backedUp: false);
    await partition(metadata, 'documents', backedUp: true);

    expect(marks, [(folder(), true), (folder(), false)]);
  });

  test('stays in with an excluded partition beside a backed-up one', () async {
    final metadata = await database();

    await partition(metadata, 'documents', backedUp: true);
    await partition(metadata, 'cache', backedUp: false);

    expect(marks, [(folder(), false)]);
  });

  test('counts a backed-up partition that this run has not opened', () async {
    final first = await database();
    await partition(first, 'documents', backedUp: true);
    await partition(first, 'cache', backedUp: false);
    await closeAll();
    marks.clear();

    await partition(await database(), 'cache', backedUp: false);

    expect(marks, [(folder(), false)]);
  });

  test('is left out once the backed-up partition is switched off', () async {
    await partition(await database(), 'documents', backedUp: true);
    await closeAll();
    marks.clear();

    await partition(await database(), 'documents', backedUp: false);

    expect(marks, [(folder(), true)]);
  });

  test('told to be excluded, is, whatever the partitions are', () async {
    final metadata = await database(osBackup: false);
    expect(marks, [(folder(), true)], reason: 'before any partition');

    await partition(metadata, 'documents', backedUp: true);

    expect(marks, [(folder(), true)]);
  });

  test('told to be backed up, is, with every partition excluded', () async {
    final metadata = await database(osBackup: true);

    await partition(metadata, 'cache', backedUp: false);

    expect(marks, [(folder(), false)]);
  });

  test('a database written beside the directory is moved in, whole', () async {
    // As the earlier layout left it: made, then put where it used to be.
    final first = await database();
    final writer = await partition(first, 'a', backedUp: true);
    await writer.write('k', Uint8List.fromList([1, 2, 3]));
    await first.snapshotter.maybeWrite();
    await closeAll();
    for (final file in Directory(folder()).listSync().whereType<File>()) {
      file.renameSync('${root.path}/${file.uri.pathSegments.last}');
    }
    Directory(folder()).deleteSync();

    final again = await database();
    final reader = await partition(again, 'a', backedUp: true);

    expect(again.isNew, isFalse);
    expect((await reader.head('k'))?.size, 3);
    expect(root.listSync().whereType<File>(), isEmpty);
  });

  group('on a Mac, through the system', () {
    Future<bool> marked() async {
      final result = await Process.run('xattr', [
        '-p',
        'com.apple.metadata:com_apple_backup_excludeItem',
        folder(),
      ]);
      return result.exitCode == 0;
    }

    Future<void> open(String name, {required bool backedUp}) async {
      final metadata = await openSqliteMetadataStore(
        factory: databaseFactoryFfi,
        directory: root.path,
      );
      databases.add(metadata);
      await partition(metadata, name, backedUp: backedUp);
    }

    test('the folder carries the exclusion, and loses it again', () async {
      await open('cache', backedUp: false);
      expect(await marked(), isTrue);
      await closeAll();

      await open('documents', backedUp: true);
      expect(await marked(), isFalse);
    });
  }, testOn: 'mac-os');
}
