import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common/sqlite_api.dart' as sql;
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;
import 'package:test/test.dart';

/// A factory that fails the next [failures] opens that are not the read-only look at a
/// file, as a disk that is briefly unwell would.
class FlakyFactory implements sql.DatabaseFactory {
  FlakyFactory(this.inner);

  final sql.DatabaseFactory inner;
  int failures = 0;

  @override
  Future<sql.Database> openDatabase(
    String path, {
    sql.OpenDatabaseOptions? options,
  }) {
    if (failures > 0 && options?.readOnly != true) {
      failures--;
      throw StateError('the disk is unwell');
    }
    return inner.openDatabase(path, options: options);
  }

  @override
  Future<String> getDatabasesPath() => inner.getDatabasesPath();

  @override
  Future<void> setDatabasesPath(String path) => inner.setDatabasesPath(path);

  @override
  Future<void> deleteDatabase(String path) => inner.deleteDatabase(path);

  @override
  Future<bool> databaseExists(String path) => inner.databaseExists(path);

  @override
  Future<void> writeDatabaseBytes(String path, Uint8List bytes) =>
      inner.writeDatabaseBytes(path, bytes);

  @override
  Future<Uint8List> readDatabaseBytes(String path) =>
      inner.readDatabaseBytes(path);
}

void main() {
  late Directory dir;
  late String path;
  var clock = DateTime.utc(2026, 11, 29, 12);
  final info = ObjectInfo(
    key: 'k',
    size: 7,
    lastModified: DateTime.utc(2026, 11, 29),
  );

  setUpAll(sqfliteFfiInit);

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('cellar_idb_open_');
    path = '${dir.path}/meta/meta.db';
    Directory('${dir.path}/meta').createSync();
    clock = DateTime.utc(2026, 11, 29, 12);
  });

  tearDown(() => dir.delete(recursive: true));

  Future<OpenedMetadata> open({
    String format = 'test 1',
    sql.DatabaseFactory? factory,
  }) => openSqliteMetadataStore(
    factory: factory ?? databaseFactoryFfi,
    directory: dir.path,
    name: 'meta.db',
    format: format,
    now: () => clock,
  );

  Future<void> seed(OpenedMetadata opened, {int records = 3}) async {
    for (var i = 0; i < records; i++) {
      await opened.store.commit('files', info.copyWith(key: 'k$i'));
    }
  }

  /// Runs [body] on a file with plain sqflite.
  Future<T> plain<T>(
    String file,
    Future<T> Function(sql.Database db) body,
  ) async {
    final db = await databaseFactoryFfi.openDatabase(
      file,
      options: sql.OpenDatabaseOptions(readOnly: true, singleInstance: false),
    );
    try {
      return await body(db);
    } finally {
      await db.close();
    }
  }

  List<File> aside(String pattern) => [
    for (final entity in Directory('${dir.path}/meta').listSync())
      if (entity is File && entity.path.contains(pattern)) entity,
  ];

  Future<void> tamper(String sqlText) async {
    final db = await databaseFactoryFfi.openDatabase(
      path,
      options: sql.OpenDatabaseOptions(singleInstance: false),
    );
    await db.execute(sqlText);
    await db.close();
  }

  Set<MetadataOpenEventKind> kinds(OpenedMetadata o) =>
      o.events.map((e) => e.kind).toSet();

  group('the first open and the next', () {
    test('a new database is made, and the caller is told to repair', () async {
      final opened = await open();
      expect(opened.isNew, isTrue);
      expect(kinds(opened), {MetadataOpenEventKind.created});
      await opened.store.close();
    });

    test('the next open finds it as it was, and asks for nothing', () async {
      var opened = await open();
      await seed(opened);
      await opened.store.close();
      opened = await open();
      expect(opened.isNew, isFalse);
      expect(opened.events, isEmpty);
      expect(await opened.store.list('files', ''), hasLength(3));
      await opened.store.close();
    });
  });

  group('a file idb_sqflite would damage', () {
    Future<void> seeded() async {
      final opened = await open();
      await seed(opened);
      await opened.store.close();
    }

    test(
      'at a newer internal version is set aside whole, and a new database is made',
      () async {
        await seeded();
        await tamper('PRAGMA user_version = 2');
        final opened = await open();
        expect(kinds(opened), contains(MetadataOpenEventKind.quarantinedNewer));
        expect(opened.isNew, isTrue);
        expect(await opened.store.list('files', ''), isEmpty);
        final kept = aside('meta.db.quarantined-').single;
        // The records are all still in what was set aside.
        final tables = await plain(
          kept.path,
          (db) => db.rawQuery('PRAGMA user_version'),
        );
        expect(tables.single['user_version'], 2);
        await opened.store.close();
      },
    );

    test('with a bad signature is set aside whole', () async {
      await seeded();
      await tamper("UPDATE __version SET signature = 'x'");
      final opened = await open();
      expect(
        kinds(opened),
        contains(MetadataOpenEventKind.quarantinedBadBookkeeping),
      );
      expect(aside('meta.db.quarantined-'), hasLength(1));
      await opened.store.close();
    });

    test('that is not a database is set aside whole', () async {
      File(path).writeAsStringSync('not a database ' * 200);
      final opened = await open();
      expect(
        kinds(opened),
        contains(MetadataOpenEventKind.quarantinedNotADatabase),
      );
      expect(aside('meta.db.quarantined-'), hasLength(1));
      expect(opened.isNew, isTrue);
      await opened.store.close();
    });

    test('a file set aside leaves no journal beside the new database', () async {
      // Left beside the path, a journal would be taken by SQLite for the new
      // database's, and rolled back into it. The look rolls one back first (E25),
      // and the set-aside moves whatever is left with the file (E29).
      File(path).writeAsStringSync('not a database ' * 200);
      File('$path-journal').writeAsBytesSync(List.filled(4096, 7));
      final opened = await open();
      expect(
        kinds(opened),
        contains(MetadataOpenEventKind.quarantinedNotADatabase),
      );
      expect(
        File('$path-journal').existsSync() &&
            File('$path-journal').lengthSync() == 4096,
        isFalse,
        reason: 'the old journal is not beside the new database',
      );
      await opened.store.close();
    });

    test('only the newest quarantined file is kept', () async {
      for (var i = 0; i < 3; i++) {
        File(path).writeAsStringSync('not a database $i ' * 200);
        clock = clock.add(const Duration(hours: 1));
        final opened = await open();
        await opened.store.close();
      }
      final left = aside('meta.db.quarantined-');
      expect(left, hasLength(1));
      expect(left.single.readAsStringSync(), startsWith('not a database 2'));
    });

    test('a quarantined file is deleted after 30 days', () async {
      File(path).writeAsStringSync('not a database ' * 200);
      var opened = await open();
      await opened.store.close();
      final kept = aside('meta.db.quarantined-').single;
      kept.setLastModifiedSync(clock.subtract(const Duration(days: 31)));
      opened = await open();
      expect(aside('meta.db.quarantined-'), isEmpty);
      expect(kinds(opened), contains(MetadataOpenEventKind.removedOld));
      await opened.store.close();
    });
  });

  group('a change of format', () {
    test(
      'copies the file aside before it is opened, with its records',
      () async {
        var opened = await open(format: 'old');
        await seed(opened);
        await opened.store.close();
        opened = await open(format: 'new');
        expect(
          kinds(opened),
          contains(MetadataOpenEventKind.copiedBeforeUpgrade),
        );
        final copy = File('$path.before-upgrade');
        expect(copy.existsSync(), isTrue);
        final inCopy = await IdbFileMetadataStore.open(
          getIdbFactorySqflite(databaseFactoryFfi),
          copy.path,
        );
        expect(await inCopy.list('files', ''), hasLength(3));
        await inCopy.close();
        await opened.store.close();
      },
    );

    test('a file with nothing written down about it is copied too', () async {
      var opened = await open();
      await opened.store.close();
      File('$path.state.json').deleteSync();
      opened = await open();
      expect(
        kinds(opened),
        contains(MetadataOpenEventKind.copiedBeforeUpgrade),
      );
      await opened.store.close();
    });

    test('no copy is made when the format is the same', () async {
      var opened = await open(format: 'same');
      await opened.store.close();
      opened = await open(format: 'same');
      expect(File('$path.before-upgrade').existsSync(), isFalse);
      await opened.store.close();
    });

    Future<void> launches(
      int n, {
      Duration apart = const Duration(days: 1),
    }) async {
      for (var i = 0; i < n; i++) {
        clock = clock.add(apart);
        final opened = await open(format: 'new');
        await opened.store.close();
      }
    }

    Future<void> upgrade() async {
      var opened = await open(format: 'old');
      await opened.store.close();
      clock = clock.add(const Duration(hours: 1));
      opened = await open(format: 'new');
      await opened.store.close();
    }

    test(
      'is kept until three later launches and seven days have passed',
      () async {
        await upgrade();
        await launches(2, apart: const Duration(days: 4));
        expect(
          File('$path.before-upgrade').existsSync(),
          isTrue,
          reason: 'two launches',
        );
        await launches(1, apart: const Duration(days: 4));
        expect(File('$path.before-upgrade').existsSync(), isFalse);
      },
    );

    test(
      'is kept while seven days have not passed, however many launches',
      () async {
        await upgrade();
        await launches(5, apart: const Duration(hours: 1));
        expect(File('$path.before-upgrade').existsSync(), isTrue);
      },
    );

    test('only one copy is kept: the next upgrade replaces it', () async {
      await upgrade();
      final opened = await open(format: 'newer');
      expect(File('$path.before-upgrade').existsSync(), isTrue);
      expect(aside('before-upgrade'), hasLength(1));
      await opened.store.close();
    });
  });

  group('the consistency check', () {
    test(
      'a total that is wrong marks every partition for a repair, which puts it right',
      () async {
        List<DataEntry> files() => [
          for (var i = 0; i < 3; i++)
            DataEntry(
              key: 'k$i',
              size: 7,
              modified: DateTime.utc(2026, 11, 29),
            ),
        ];
        // A database in use: its partition has been repaired once.
        var opened = await open();
        await seed(opened);
        await opened.store.repair('files', Stream.fromIterable(files()));
        expect((await opened.store.repairState('files')).done, isTrue);
        await opened.store.close();
        // A total that does not match the records, as damage could leave.
        final idb = await getIdbFactorySqflite(databaseFactoryFfi).open(path);
        final txn = idb.transaction('totals', 'readwrite');
        await txn.objectStore('totals').put({
          'partition': 'files',
          'bytes': 21,
          'count': 99,
        });
        await txn.completed;
        idb.close();

        opened = await open();
        expect(opened.isNew, isFalse, reason: 'the file is the same one');
        expect(
          kinds(opened),
          contains(MetadataOpenEventKind.consistencyCheckFailed),
        );
        expect((await opened.store.repairState('files')).done, isFalse);
        clock = clock.add(const Duration(hours: 1));
        await opened.store.repair('files', Stream.fromIterable(files()));
        expect(await opened.store.check(), isEmpty);
        expect(await opened.store.totalBytes(partition: 'files'), 21);
        expect(await opened.store.count('files'), 3);
        await opened.store.close();
      },
    );
  });

  group('a file that will not open', () {
    test('once is tried again and opens', () async {
      final flaky = FlakyFactory(databaseFactoryFfi);
      var opened = await open(factory: flaky);
      await seed(opened);
      await opened.store.close();
      flaky.failures = 1;
      opened = await open(factory: flaky);
      expect(opened.isNew, isFalse);
      expect(await opened.store.list('files', ''), hasLength(3));
      await opened.store.close();
    });

    test('twice is set aside, and a usable store is made', () async {
      final flaky = FlakyFactory(databaseFactoryFfi);
      var opened = await open(factory: flaky);
      await seed(opened);
      await opened.store.close();
      flaky.failures = 2;
      opened = await open(factory: flaky);
      expect(
        kinds(opened),
        contains(MetadataOpenEventKind.quarantinedUnopenable),
      );
      expect(opened.isNew, isTrue);
      expect(aside('meta.db.quarantined-'), hasLength(1));
      await opened.store.commit('files', info);
      expect(await opened.store.list('files', ''), hasLength(1));
      await opened.store.close();
    });
  });

  test('the format names the idb_sqflite the pubspec pins', () {
    final pubspec = File('pubspec.yaml').readAsStringSync();
    final pin = RegExp(
      r'idb_sqflite:\s*\n\s*git:\s*\n\s*url: [^\n]+\n\s*ref: ([0-9a-f]+)',
    ).firstMatch(pubspec)!.group(1)!;
    expect(metadataFormat, contains('idb_sqflite ${pin.substring(0, 7)}'));
  });
}
