import 'dart:io';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:idb_sqflite/idb_sqflite.dart';
import 'package:sqflite_common/sqlite_api.dart'
    as sql
    show Database, OpenDatabaseOptions;
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;
import 'package:test/test.dart';

/// What the guard exists for, shown on `idb_sqflite` itself: each hazard is made on a
/// real file, first without the guard (to show it is real, on the version we pin) and
/// then with it.
void main() {
  late Directory dir;
  late String path;
  final info = ObjectInfo(
    key: 'k',
    size: 7,
    lastModified: DateTime.utc(2026, 11, 29),
    metadata: const {'a': 'b'},
  );

  setUpAll(sqfliteFfiInit);

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('cellar_idb_guard_');
    path = '${dir.path}/meta.db';
  });

  tearDown(() => dir.delete(recursive: true));

  /// A database `idb_sqflite` wrote, holding three records.
  Future<void> seed() async {
    final store = await IdbFileMetadataStore.open(
      getIdbFactorySqflite(databaseFactoryFfi),
      path,
    );
    for (final key in ['a', 'b', 'c']) {
      await store.commit('files', info.copyWith(key: key));
    }
    await store.close();
  }

  /// Runs [body] on the file with plain sqflite, as another program (or another
  /// release of the package) would.
  Future<T> plain<T>(Future<T> Function(sql.Database db) body) async {
    final db = await databaseFactoryFfi.openDatabase(
      path,
      options: sql.OpenDatabaseOptions(singleInstance: false),
    );
    try {
      return await body(db);
    } finally {
      await db.close();
    }
  }

  Future<int> rowsLeft(IdbFileMetadataStore store) async =>
      (await store.list('files', '')).length;

  group('inspectSqliteFile', () {
    Future<SqliteFileState> state() async =>
        (await inspectSqliteFile(databaseFactoryFfi, path)).state;

    test('no file is missing', () async {
      expect(await state(), SqliteFileState.missing);
    });

    test('a database idb_sqflite wrote is ok, and is left as it was', () async {
      await seed();
      expect(await state(), SqliteFileState.ok);
      expect(await state(), SqliteFileState.ok);
    });

    test('a newer internal version is told apart from a known one', () async {
      await seed();
      await plain<void>((db) => db.execute('PRAGMA user_version = 2'));
      final found = await inspectSqliteFile(databaseFactoryFfi, path);
      expect(found.state, SqliteFileState.newerThanKnown);
      expect(found.internalVersion, 2);
    });

    test('another signature is bad bookkeeping', () async {
      await seed();
      await plain<void>(
        (db) => db.execute("UPDATE __version SET signature = 'x'"),
      );
      expect(await state(), SqliteFileState.badBookkeeping);
    });

    test('two rows, or none, in the version table are bad bookkeeping', () async {
      await seed();
      await plain<void>(
        (db) => db.execute(
          "INSERT INTO __version (value, signature) VALUES (1, 'com.tekartik.idb')",
        ),
      );
      expect(await state(), SqliteFileState.badBookkeeping);
      await plain<void>((db) => db.execute('DELETE FROM __version'));
      expect(await state(), SqliteFileState.badBookkeeping);
    });

    test('a database with no version table is bad bookkeeping', () async {
      await plain<void>((db) => db.execute('CREATE TABLE other (x INT)'));
      expect(await state(), SqliteFileState.badBookkeeping);
    });

    test('a file that is not a database is told so', () async {
      File(path).writeAsStringSync('this is not a database ' * 100);
      expect(await state(), SqliteFileState.notADatabase);
    });
  });

  group('a file at a newer internal version', () {
    test(
      'is emptied by idb_sqflite without an error, which is why there is a guard',
      () async {
        await seed();
        await plain<void>((db) => db.execute('PRAGMA user_version = 2'));
        final store = await IdbFileMetadataStore.open(
          getIdbFactorySqflite(databaseFactoryFfi),
          path,
        );
        expect(await rowsLeft(store), 0);
        await store.close();
      },
    );

    test(
      'is refused by the guarded factory, and every row is still there',
      () async {
        await seed();
        await plain<void>((db) => db.execute('PRAGMA user_version = 2'));
        await expectLater(
          IdbFileMetadataStore.open(
            getIdbFactorySqflite(GuardedDatabaseFactory(databaseFactoryFfi)),
            path,
          ),
          throwsA(isA<DatabaseDowngradeRefused>()),
        );
        expect(
          await plain<List<Map<String, Object?>>>(
            (db) => db.rawQuery('PRAGMA user_version'),
          ),
          [
            {'user_version': 2},
          ],
        );
        await plain<void>((db) => db.execute('PRAGMA user_version = 1'));
        final store = await IdbFileMetadataStore.open(
          getIdbFactorySqflite(GuardedDatabaseFactory(databaseFactoryFfi)),
          path,
        );
        expect(await rowsLeft(store), 3);
        await store.close();
      },
    );
  });

  group('a file with bad bookkeeping', () {
    test(
      'loses its rows when idb_sqflite opens it, which is why it is looked at first',
      () async {
        await seed();
        await plain<void>(
          (db) => db.execute("UPDATE __version SET signature = 'x'"),
        );
        Object? failure;
        var left = -1;
        try {
          final store = await IdbFileMetadataStore.open(
            getIdbFactorySqflite(databaseFactoryFfi),
            path,
          );
          left = await rowsLeft(store);
          await store.close();
        } catch (error) {
          failure = error;
        }
        // Either it fails or the records are gone: it is never the three it had.
        expect(
          failure != null || left != 3,
          isTrue,
          reason: 'left $left, $failure',
        );
      },
    );
  });

  group('the guarded factory', () {
    test('passes everything else through', () async {
      final guarded = GuardedDatabaseFactory(databaseFactoryFfi);
      await seed();
      expect(await guarded.databaseExists(path), isTrue);
      final store = await IdbFileMetadataStore.open(
        getIdbFactorySqflite(guarded),
        path,
      );
      expect(await rowsLeft(store), 3);
      await store.close();
    });
  });
}
