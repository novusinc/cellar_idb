@TestOn('vm')
library;

// Seeded runs of what an application does with its cache, and of what goes wrong around
// it, checked against a model of what may be there.
//
// Each seed starts with 1,200 files and no database (one that was lost), and runs ten
// sessions, each a life of the application:
//
// - **What the application does**, from one tab or two at once (two connections to one
//   database, over one folder), several callers in each: writes from bytes, from a
//   stream and by moving a file in, reads whole and in part, lookups, deletes, copies,
//   metadata changes, and a sign-out that deletes a user's prefix. Each caller has keys
//   of its own (the contract leaves two writers of one key to the caller), and a
//   sign-out waits for the callers in hand, as the application's own lock would make it.
// - **What goes wrong in a session**: a kill of one tab at any point of any operation
//   (everything it would do after that point is not done); a session too short for
//   the rebuild to finish; files removed from outside while it runs.
// - **What goes wrong between sessions**: the database deleted or corrupted, the
//   snapshot deleted, files removed by the OS while the application was closed, and
//   files that appear with no record.
//
// The rebuild that a lost database starts runs in the background of the next session,
// with the callers at work and a pause between its pages, so that their changes land
// ahead of its walk, behind it, and in the middle of its pages.
//
// What is checked:
//
// - **Every read** returns the bytes of a version the model allows for the key (one
//   that was acknowledged, or, after a kill, the one in flight), never a mix of two or
//   bytes that were deleted; and a key the model says is absent is not found.
// - **After every open**: nothing is left owed or staged.
// - **At the end of every session that was not cut short**: every record has a file of
//   its size and every file has a record (for every key that nothing outside touched),
//   the totals are those of the records, the database passes its check, and a lookup
//   agrees with a read.
// - **At the end of every seed**: after a full rebuild, the files and the records are
//   exactly in sync, and every key reads as the model allows.
//
//   CELLAR_IDB_SCENARIO_SEEDS=200 dart test test/scenarios_test.dart
//
// runs more seeds; a failure names its seed, which reproduces it.
import 'dart:async';
import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:idb_sqflite/idb_sqflite.dart' show getIdbFactorySqflite;
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;
import 'package:test/test.dart';

import 'support/dying_metadata_store.dart';
import 'support/faulty_data_store.dart';
import 'support/in_sync.dart';

/// The two users whose files the partition holds: a sign-out deletes one's prefix.
const List<String> users = ['u1/', 'u2/'];

/// Files a user has before the first session.
const int filesPerUser = 600;

/// Sessions in a seed.
const int sessions = 10;

String keyOf(String user, int i) => '$user${i.toString().padLeft(4, '0')}';

/// The keys the callers work on: spread through the partition, so that the walk of a
/// rebuild reaches them at different times.
final List<String> hotKeys = [
  for (final user in users)
    for (var i = 25; i < filesPerUser; i += 50) keyOf(user, i),
];

/// The bytes of version [v] of an object: the version is in its first four bytes, and
/// every other byte says it too, so that a mix of two versions is seen.
Uint8List content(int v) {
  final bytes = Uint8List(8 + v % 61);
  ByteData.sublistView(bytes).setUint32(0, v);
  for (var i = 4; i < bytes.length; i++) {
    bytes[i] = v & 0xff;
  }
  return bytes;
}

/// The version [bytes] are of. Fails on bytes that are not one whole version.
int versionOf(Uint8List bytes) {
  expect(bytes.length, greaterThanOrEqualTo(8), reason: 'torn: $bytes');
  final v = ByteData.sublistView(bytes).getUint32(0);
  expect(bytes, content(v), reason: 'not one whole version');
  return v;
}

int sizeOf(int v) => 8 + v % 61;

/// What may be at each key. A key is absent (null) or holds a version; after an
/// operation that may or may not have happened (a kill in its middle), either.
class Model {
  final Map<String, Set<int?>> allowed = {};

  /// Keys changed from outside (a file removed or added behind the cache's back): until
  /// the cache next writes them, deletes them, or rebuilds, its record may disagree
  /// with the file.
  final Set<String> outside = {};

  int _next = 1;

  /// What happened to each key, in order, for the message of a failure.
  final Map<String, List<String>> history = {};

  /// Where the story is: the session, said in each line of [history].
  String at = '';

  void _tell(String key, String what) => (history[key] ??= []).add('$at $what');

  int newVersion() => _next++;

  Set<int?> of(String key) => allowed[key] ?? const {null};

  /// An operation that will leave [key] at [value] has begun.
  void begin(String key, int? value, [String what = '']) {
    _tell(key, 'begin $what $value');
    allowed[key] = {...of(key), value};
  }

  /// It was acknowledged: [key] is [value] now.
  void settle(String key, int? value, [String what = '']) {
    _tell(key, 'acknowledged $what $value');
    allowed[key] = {value};
    outside.remove(key);
  }

  /// Something outside the cache changed [key]: it may hold [values] now.
  void changedOutside(String key, Set<int?> values, String what) {
    _tell(key, 'outside: $what, now $values');
    allowed[key] = values;
    outside.add(key);
  }

  /// [key] was seen to hold [value], with nothing in flight: it is that now.
  void saw(String key, int? value) {
    _tell(key, 'read $value');
    expect(
      of(key),
      contains(value),
      reason:
          '$key read as $value; its history:\n  '
          '${history[key]?.join('\n  ')}',
    );
    allowed[key] = {value};
  }
}

/// A shared lock for the callers and an exclusive one for a sign-out, which in the
/// application is its own lock: a sign-out does not run while a caller is in the middle
/// of one of its keys.
class Gate {
  Future<void> _exclusive = Future.value();
  int _shared = 0;
  Completer<void>? _drained;

  Future<T> shared<T>(Future<T> Function() body) async {
    while (true) {
      final pending = _exclusive;
      await pending;
      if (identical(pending, _exclusive)) break;
    }
    _shared++;
    try {
      return await body();
    } finally {
      if (--_shared == 0) {
        _drained?.complete();
        _drained = null;
      }
    }
  }

  Future<T> exclusive<T>(Future<T> Function() body) async {
    final previous = _exclusive;
    final mine = Completer<void>();
    _exclusive = mine.future;
    await previous;
    while (_shared > 0) {
      await (_drained ??= Completer<void>()).future;
    }
    try {
      return await body();
    } finally {
      mine.complete();
    }
  }
}

/// One tab: its connection to the database, its backend, and what can kill it.
class Tab {
  Tab(this.name, this.store, this.data, this.dying, this.backend, this.close);

  /// Which tab it is, in the story.
  final String name;

  final IdbFileMetadataStore store;
  final FaultyDataStore data;
  final DyingMetadataStore dying;
  final ComposedBackend backend;
  final Future<void> Function() close;

  /// Kills it: nothing it would do after this moment is done.
  void kill() {
    data.dead = true;
    dying.dead = true;
  }

  bool get dead => data.dead;
}

void main() {
  setUpAll(sqfliteFfiInit);

  final seeds =
      int.tryParse(Platform.environment['CELLAR_IDB_SCENARIO_SEEDS'] ?? '') ??
      6;
  for (var seed = 1; seed <= seeds; seed++) {
    test(
      'seed $seed',
      () => runSeed(seed),
      timeout: const Timeout(Duration(minutes: 3)),
    );
  }
}

Future<void> runSeed(int seed) async {
  final random = Random(seed);
  final dir = await Directory.systemTemp.createTemp('cellar_idb_scenario_');
  final dataPath = '${dir.path}/data';
  final importsPath = '${dir.path}/imports';
  Directory(importsPath).createSync(recursive: true);
  final files = FileDataStore(dataPath);
  final model = Model();
  final path = '${dir.path}/meta.db';
  // A clock ahead of the real one by two minutes a session: what a session left is
  // older than any tab's minute of grace by the next.
  var ahead = Duration.zero;
  DateTime now() => DateTime.now().add(ahead);
  final story = <String>[];

  try {
    // Files with no database: the first session finds a database that was lost.
    for (final user in users) {
      for (var i = 0; i < filesPerUser; i++) {
        final v = model.newVersion();
        await files.write(keyOf(user, i), content(v));
        model.settle(keyOf(user, i), v);
      }
    }

    for (var session = 0; session < sessions; session++) {
      if (session > 0) {
        model.at = 'closed';
        story.add(await betweenSessions(random, dir.path, files, model));
      }
      ahead += const Duration(minutes: 2);
      await runSession(
        random,
        story: story,
        path: path,
        dataPath: dataPath,
        importsPath: importsPath,
        files: files,
        model: model,
        now: now,
      );
    }

    // Last: a full rebuild, and then everything is exactly in sync.
    ahead += const Duration(minutes: 2);
    final opened = await openSqliteMetadataStore(
      factory: databaseFactoryFfi,
      directory: dir.path,
      name: 'meta.db',
      now: now,
    );
    final backend = await ComposedBackend.open(
      partition: 'files',
      data: files,
      metadata: opened.store,
      now: now,
    );
    await backend.rebuilt;
    await opened.store.markRebuildNeeded('files');
    final listing = await files.list('')
      ..sort((a, b) => a.key.compareTo(b.key));
    await opened.store.rebuild('files', Stream.fromIterable(listing));
    await expectInSync(files, opened.store);
    model.outside.clear();
    await verifyKeys(backend, model, model.allowed.keys);
    await backend.dispose();
    await opened.store.close();
  } catch (error) {
    // The seed reproduces it; the story says what led there.
    printOnFailure('seed $seed:\n  ${story.join('\n  ')}');
    rethrow;
  } finally {
    await dir.delete(recursive: true);
  }
}

/// What happens to the storage while the application is closed. Returns what it did.
Future<String> betweenSessions(
  Random random,
  String dir,
  FileDataStore files,
  Model model,
) async {
  final roll = random.nextInt(100);
  if (roll < 12) {
    File('$dir/meta.db').deleteSync();
    return 'the database was deleted';
  }
  if (roll < 18) {
    final file = File('$dir/meta.db');
    final bytes = file.readAsBytesSync();
    bytes.fillRange(0, min(4096, bytes.length), 0x41);
    file.writeAsBytesSync(bytes);
    return 'the database was corrupted';
  }
  if (roll < 24) {
    final snapshot = File('$dir/meta.db.snapshot.gz');
    if (snapshot.existsSync()) snapshot.deleteSync();
    return 'the snapshot was deleted';
  }
  if (roll < 40) {
    // The OS clears a cache folder, or part of it, oldest files first or not.
    final present = [
      for (final entry in model.allowed.entries)
        if (!entry.value.contains(null)) entry.key,
    ]..sort();
    final oldestFirst = random.nextBool();
    final count = 1 + random.nextInt(40);
    final gone = oldestFirst
        ? present.take(count).toList()
        : (present..shuffle(random)).take(count).toList();
    for (final key in gone) {
      await files.delete(key);
      // A write that a kill left owed is still to be finished, from bytes that are
      // staged and not at the key: it may yet land. Only what was at the key is gone.
      final known = model.of(key);
      model.changedOutside(
        key,
        known.length == 1 ? {null} : {...known, null},
        'the OS removed its file',
      );
    }
    return 'the OS removed ${gone.length} files'
        '${oldestFirst ? ', oldest first' : ''}';
  }
  if (roll < 46) {
    // Files that appear with no record: a restore, or another version of the app.
    final absent = [
      for (final entry in model.allowed.entries)
        if (entry.value.length == 1 &&
            entry.value.single == null &&
            !model.outside.contains(entry.key))
          entry.key,
    ];
    absent.shuffle(random);
    final added = absent.take(1 + random.nextInt(5)).toList();
    for (final key in added) {
      final v = model.newVersion();
      await files.write(key, content(v));
      model.changedOutside(key, {null, v}, 'a file appeared');
    }
    return '${added.length} files appeared with no record';
  }
  return 'nothing happened while it was closed';
}

/// One life of the application, told to [story] as it goes.
Future<void> runSession(
  Random random, {
  required List<String> story,
  required String path,
  required String dataPath,
  required String importsPath,
  required FileDataStore files,
  required Model model,
  required DateTime Function() now,
}) async {
  final errors = <(Object, StackTrace)>[];
  final tabCount = random.nextInt(3) == 0 ? 2 : 1;
  final pause = Duration(milliseconds: random.nextInt(3));
  final killAt = random.nextInt(100) < 35
      ? (tab: random.nextInt(tabCount), op: random.nextInt(60))
      : null;
  final short = random.nextInt(100) < 25;
  final tabs = <Tab>[];
  OpenedMetadata? opened;
  for (var t = 0; t < tabCount; t++) {
    final IdbFileMetadataStore store;
    if (t == 0) {
      // The first tab opens the database as the application does: checked, set aside
      // when it is damaged, made again when it is missing.
      opened = await openSqliteMetadataStore(
        factory: databaseFactoryFfi,
        directory: File(path).parent.path,
        name: 'meta.db',
        now: now,
      );
      store = opened.store;
    } else {
      store = await IdbFileMetadataStore.open(
        getIdbFactorySqflite(databaseFactoryFfi),
        path,
        now: now,
      );
    }
    final data = FaultyDataStore(FileDataStore(dataPath));
    final dying = DyingMetadataStore(store);
    final backend = await ComposedBackend.open(
      partition: 'files',
      data: data,
      metadata: dying,
      // Another tab may be in the middle of a write: a minute of grace.
      staleAfter: const Duration(minutes: 1),
      rebuildPause: pause,
      now: now,
      onError: (error, stackTrace) => errors.add((error, stackTrace)),
    );
    tabs.add(Tab('tab $t', store, data, dying, backend, store.close));
    if (t == 0) {
      // What the last session left is finished before the backend is used.
      expect(await store.owedOperations('files'), isEmpty, reason: 'owed');
      expect(await files.listStaged(), isEmpty, reason: 'staged');
    }
  }
  final number = story.where((line) => line.startsWith('session')).length;
  model.at = 'session $number';
  story.add(
    [
      'session $number: $tabCount tab(s)',
      if (opened!.isNew) 'a new database',
      if (short) 'cut short',
      if (killAt != null) 'tab ${killAt.tab} to be killed at ${killAt.op}',
    ].join(', '),
  );

  // The callers: three a tab, with keys of their own.
  final callers = tabCount * 3;
  final gate = Gate();
  var ops = 0;
  Future<void> caller(int index) async {
    final tab = tabs[index % tabCount];
    final mine = [
      for (var i = index; i < hotKeys.length; i += callers) hotKeys[i],
    ];
    final count = short ? random.nextInt(4) : 5 + random.nextInt(20);
    for (var n = 0; n < count && !tab.dead; n++) {
      if (ops++ == killAt?.op) {
        tabs[killAt!.tab].kill();
        story.add('  tab ${killAt.tab} killed at operation ${killAt.op}');
      }
      try {
        await operate(random, tab, gate, mine, model, importsPath);
      } on Killed {
        return;
      } catch (error) {
        // A tab that was killed fails in whatever way its stores do.
        if (tab.dead) return;
        rethrow;
      }
    }
  }

  await Future.wait([for (var i = 0; i < callers; i++) caller(i)]);
  final killed = tabs.where((tab) => tab.dead).length;

  if (!short && killed == 0) {
    for (final tab in tabs) {
      await tab.backend.rebuilt;
    }
    final state = await tabs.first.store.rebuildState('files');
    expect(state.done, isTrue, reason: 'the rebuild finished: $state');
    for (final tab in tabs) {
      await tab.backend.flush();
    }
    await verifySession(tabs.first, files, model);
    // The application writes a snapshot now and then.
    if (random.nextBool()) await opened.snapshotter.maybeWrite();
  }
  for (final tab in tabs) {
    await tab.backend.dispose();
  }
  // Closed once every tab is done with it: on SQLite one process's tabs share one
  // connection (sqflite gives the same one for the same path).
  for (final tab in tabs) {
    try {
      await tab.close();
    } on Object {
      // Closed already, through another tab.
    }
  }
  final unexpected = [
    for (final (error, stackTrace) in errors)
      if (error is! Killed) '$error\n$stackTrace',
  ];
  if (killed == 0) expect(unexpected, isEmpty, reason: 'errors told');
  story.add('  $ops operations${killed > 0 ? ', killed' : ''}');
}

/// One operation of a caller on one of its keys [mine], checked against [model].
Future<void> operate(
  Random random,
  Tab tab,
  Gate gate,
  List<String> mine,
  Model model,
  String importsPath,
) async {
  final backend = tab.backend;
  final key = mine[random.nextInt(mine.length)];
  final roll = random.nextInt(100);

  if (roll < 1) {
    // A sign-out: the user's prefix goes, with everything under it.
    final user = users[random.nextInt(users.length)];
    await gate.exclusive(() async {
      final under = [
        for (final k in model.allowed.keys)
          if (k.startsWith(user)) k,
      ];
      for (final k in under) {
        model.begin(k, null, '${tab.name} sign-out of $user');
      }
      await backend.deletePrefix(user);
      for (final k in under) {
        model.settle(k, null, '${tab.name} sign-out of $user');
      }
    });
    return;
  }

  await gate.shared(() async {
    if (roll < 23) {
      final v = model.newVersion();
      model.begin(key, v, '${tab.name} write');
      await backend.write(
        key,
        content(v),
        WriteOptions(contentType: 'test/v', metadata: {'v': '$v'}),
      );
      model.settle(key, v, '${tab.name} write');
    } else if (roll < 31) {
      final v = model.newVersion();
      model.begin(key, v, '${tab.name} stream write');
      final bytes = content(v);
      await backend.writeStream(
        key,
        Stream.fromIterable([bytes.sublist(0, 4), bytes.sublist(4)]),
      );
      model.settle(key, v, '${tab.name} stream write');
    } else if (roll < 36) {
      final v = model.newVersion();
      final source = File('$importsPath/$v')..writeAsBytesSync(content(v));
      model.begin(key, v, '${tab.name} import');
      await backend.importFile(key, source.path, move: random.nextBool());
      model.settle(key, v, '${tab.name} import');
    } else if (roll < 56) {
      try {
        model.saw(key, versionOf(await backend.read(key)));
      } on FileNotFoundError {
        model.saw(key, null);
      }
    } else if (roll < 61) {
      final known = model.of(key);
      try {
        final part = await backend.readRange(key, start: 4, length: 3);
        expect(
          known.where((v) => v != null && part.every((b) => b == v & 0xff)),
          isNotEmpty,
          reason: '$key ranged read $part of $known',
        );
      } on FileNotFoundError {
        expect(known, contains(null), reason: '$key not found');
      } on RangeError {
        // Never: every version is longer than seven bytes.
        rethrow;
      }
    } else if (roll < 73) {
      final info = await backend.head(key);
      if (!model.outside.contains(key)) {
        expect(
          {for (final v in model.of(key)) v == null ? null : sizeOf(v)},
          contains(info?.size),
          reason: '$key looked up as $info',
        );
      }
    } else if (roll < 83) {
      model.begin(key, null, '${tab.name} delete');
      await backend.delete(key);
      model.settle(key, null, '${tab.name} delete');
    } else if (roll < 89) {
      // A copy between two keys of this caller, from one that is settled.
      final to = mine[random.nextInt(mine.length)];
      final from = model.of(key);
      if (to == key || from.length != 1 || model.outside.contains(key)) return;
      final v = from.single;
      if (v == null) {
        await expectLater(
          backend.copy(key, to),
          throwsA(isA<FileNotFoundError>()),
        );
        return;
      }
      model.begin(to, v, '${tab.name} copy from $key');
      await backend.copy(key, to);
      model.settle(to, v, '${tab.name} copy from $key');
    } else if (roll < 94) {
      final known = model.of(key);
      if (known.length != 1 || known.single == null) return;
      if (model.outside.contains(key)) return;
      await backend.updateMetadata(key, metadata: {'note': 'changed'});
    } else {
      // A file removed from outside while the application runs.
      if (model.of(key).length != 1) return;
      await tab.data.inner.delete(key);
      model.changedOutside(key, {null}, 'removed while running');
    }
  });
}

/// What must hold at the end of a session that ran its course.
Future<void> verifySession(Tab tab, FileDataStore files, Model model) async {
  final store = tab.store;
  expect(await files.listStaged(), isEmpty, reason: 'nothing left staged');
  expect(await store.owedOperations('files'), isEmpty, reason: 'nothing owed');
  expect(await store.check(), isEmpty);
  final records = {
    for (final info in await store.list('files', '')) info.key: info.size,
  };
  expect(
    await store.totalBytes(partition: 'files'),
    records.values.fold<int>(0, (a, b) => a + b),
    reason: 'the total is that of the records',
  );
  final onDisk = {
    for (final entry in await files.list('')) entry.key: entry.size,
  };
  for (final key in {...records.keys, ...onDisk.keys}) {
    if (model.outside.contains(key)) continue;
    expect(records[key], onDisk[key], reason: '$key: record and file');
  }
  // A sample of keys: every one the callers work on, and some of the rest.
  final rest = model.allowed.keys.where((k) => !hotKeys.contains(k)).toList()
    ..shuffle(Random(records.length));
  await verifyKeys(tab.backend, model, [...hotKeys, ...rest.take(80)]);
}

/// Every key of [keys] reads as [model] allows, and, unless it was changed from
/// outside, a lookup agrees with the read.
Future<void> verifyKeys(
  ComposedBackend backend,
  Model model,
  Iterable<String> keys,
) async {
  for (final key in keys.toList()) {
    int? seen;
    try {
      seen = versionOf(await backend.read(key));
    } on FileNotFoundError {
      seen = null;
    }
    model.saw(key, seen);
    if (model.outside.contains(key)) continue;
    final info = await backend.head(key);
    expect(info?.size, seen == null ? null : sizeOf(seen), reason: key);
  }
}
