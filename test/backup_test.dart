/// A data store told `osBackup: false` leaves nothing about its objects in a backup: the
/// database that holds their records goes out of backups with them.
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

/// A store of files that notes what it is asked to keep out of backups, so that the
/// tests say the same thing on every system.
class _Store extends FileDataStore {
  _Store(super.baseDir, {super.osBackup});

  final List<String> excludedAlongside = [];

  @override
  Future<void> excludeAlongside(String directory) async {
    excludedAlongside.add(directory);
  }
}

void main() {
  late Directory root;
  late String records;
  final opened = <ComposedBackend>[];
  final databases = <OpenedMetadata>[];

  setUpAll(sqfliteFfiInit);

  setUp(() async {
    root = await Directory.current.createTemp('.cellar_idb_backup_test_');
    records = '${root.path}/records';
  });

  tearDown(() async {
    for (final backend in opened) {
      await backend.dispose();
    }
    for (final database in databases) {
      await database.store.close();
    }
    opened.clear();
    databases.clear();
    await root.delete(recursive: true);
  });

  Future<OpenedMetadata> database([String? directory]) async {
    final database = await openSqliteMetadataStore(
      factory: databaseFactoryFfi,
      directory: directory ?? records,
    );
    databases.add(database);
    return database;
  }

  Future<ComposedBackend> partition(
    String name,
    DataStore data,
    OpenedMetadata database,
  ) async {
    final backend = await ComposedBackend.open(
      partition: name,
      data: data,
      metadata: database.store,
      checkOnOpen: false,
    );
    opened.add(backend);
    return backend;
  }

  _Store excluded(String name) => _Store('${root.path}/$name', osBackup: false);

  _Store backedUp(String name) => _Store('${root.path}/$name');

  test('the records of an excluded partition leave backups with it', () async {
    final first = excluded('a');
    final second = excluded('b');
    final metadata = await database();

    await partition('a', first, metadata);
    await partition('b', second, metadata);

    // One folder, excluded once.
    expect(
      [...first.excludedAlongside, ...second.excludedAlongside],
      [records],
    );
  });

  test('the records of a backed-up partition stay in backups', () async {
    final data = backedUp('a');

    await partition('a', data, await database());

    expect(data.excludedAlongside, isEmpty);
  });

  test('one database is not both, whichever comes first', () async {
    final metadata = await database();
    await partition('a', excluded('a'), metadata);

    await expectLater(
      partition('b', backedUp('b'), metadata),
      throwsStateError,
    );

    final other = await database('${root.path}/other');
    await partition('c', backedUp('c'), other);
    final late = excluded('d');
    await expectLater(partition('d', late, other), throwsStateError);
    expect(late.excludedAlongside, isEmpty);
  });

  test('a database for each kind keeps both promises', () async {
    final out = excluded('a');
    final kept = backedUp('b');

    await partition('a', out, await database());
    await partition('b', kept, await database('${root.path}/other'));

    expect(out.excludedAlongside, [records]);
    expect(kept.excludedAlongside, isEmpty);
  });

  test('a folder that holds other things is refused, not excluded', () async {
    await Directory(records).create();
    await File('$records/the-users-notes.txt').writeAsString('keep me');
    final data = excluded('a');
    final metadata = await database();

    await expectLater(partition('a', data, metadata), throwsStateError);
    // The next partition is not let through quietly.
    await expectLater(
      partition('b', excluded('b'), metadata),
      throwsStateError,
    );
    expect(data.excludedAlongside, isEmpty);
  });

  test("the database's own files do not count as other things", () async {
    final first = await database();
    final writer = await partition('a', backedUp('a'), first);
    await writer.write('k', Uint8List.fromList([1]));
    await first.snapshotter.maybeWrite();
    await File('$records/.DS_Store').writeAsString('');
    await File('$records/.cellar_idb_lock_a').writeAsString('');

    // A later launch, with the files of the earlier one still there.
    final data = excluded('a');
    await partition('a', data, await database());

    expect(data.excludedAlongside, [records]);
  });

  group('on a Mac, through the system', () {
    Future<bool> marked(String path) async {
      final result = await Process.run('xattr', [
        '-p',
        'com.apple.metadata:com_apple_backup_excludeItem',
        path,
      ]);
      return result.exitCode == 0;
    }

    test('the folder of the records carries the exclusion', () async {
      await partition(
        'a',
        FileDataStore('${root.path}/a', osBackup: false),
        await database(),
      );

      expect(await marked(records), isTrue);
    });

    test('and not that of a backed-up partition', () async {
      await partition('a', FileDataStore('${root.path}/a'), await database());

      expect(await marked(records), isFalse);
    });
  }, testOn: 'mac-os');
}
