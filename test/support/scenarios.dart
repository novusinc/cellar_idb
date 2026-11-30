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
//   the repair to finish; files removed from outside while it runs.
// - **What goes wrong between sessions**: the database deleted or corrupted, the
//   snapshot deleted, files removed by the OS while the application was closed, and
//   files that appear with no record.
//
// The repair that a lost database starts runs in the background of the next session,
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
// - **At the end of every seed**: after a full repair, the files and the records are
//   exactly in sync, and every key reads as the model allows.
//
// The same seeds run on the VM, over files and SQLite (`test/scenarios_test.dart`), and in
// Chrome, over OPFS and the browser's IndexedDB
// (`test/platform/web/scenarios_web_test.dart`). What only one platform has (a database
// file to corrupt, a snapshot, paths to import from) is a [ScenarioPlatform]'s to do or
// to decline.
//
//   CELLAR_IDB_SCENARIO_SEEDS=200 dart test test/scenarios_test.dart
//
// runs more seeds on the VM; a failure names its seed, which reproduces it.
import 'dart:async';
import 'dart:math';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:test/test.dart';

import 'dying_metadata_store.dart';
import 'faulty_data_store.dart';
import 'in_sync.dart';

/// The two users whose files the partition holds: a sign-out deletes one's prefix.
const List<String> users = ['u1/', 'u2/'];

/// Files a user has before the first session.
const int filesPerUser = 600;

/// Sessions in a seed.
const int sessions = 10;

String keyOf(String user, int i) => '$user${i.toString().padLeft(4, '0')}';

/// The keys the callers work on: spread through the partition, so that the walk of a
/// repair reaches them at different times.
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
  /// the cache next writes them, deletes them, or repairs, its record may disagree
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

  /// [key] was seen to hold [value], with nothing in flight: it is that now. A key
  /// changed from outside may still be found damaged at a later session's first read,
  /// which drops it: until the cache writes or deletes it again, it may also be absent.
  void saw(String key, int? value) {
    _tell(key, 'read $value');
    expect(
      of(key),
      contains(value),
      reason:
          '$key read as $value; its history:\n  '
          '${history[key]?.join('\n  ')}',
    );
    allowed[key] = outside.contains(key) ? {value, null} : {value};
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
  Tab(this.name, this.store, this.data, this.dying, this.backend);

  /// Which tab it is, in the story.
  final String name;

  final IdbFileMetadataStore store;
  final FaultyDataStore data;
  final DyingMetadataStore dying;
  final ComposedBackend backend;

  /// Kills it: nothing it would do after this moment is done.
  void kill() {
    data.dead = true;
    dying.dead = true;
  }

  bool get dead => data.dead;
}

/// The database as the application's first tab opens it.
class OpenedTab {
  OpenedTab(this.store, {required this.isNew, this.writeSnapshot});

  final IdbFileMetadataStore store;

  /// Whether the database was made just now (none was there, or it was set aside).
  final bool isNew;

  /// Writes a snapshot of the records, where the platform keeps one.
  final Future<void> Function()? writeSnapshot;
}

/// Where a scenario's application keeps its things, and what can happen to them while
/// it is closed: files and SQLite on the VM, OPFS and IndexedDB in a browser.
abstract interface class ScenarioPlatform {
  /// The partition's storage, as the test itself looks at it.
  DataStore get files;

  /// A data store of its own over the same storage, as a tab opens one.
  DataStore openData();

  /// Opens the database as the application's first tab does.
  Future<OpenedTab> openFirst(DateTime Function() now);

  /// Opens another connection to it, as a second tab does.
  Future<IdbFileMetadataStore> openOther(DateTime Function() now);

  /// Deletes the database, while the application is closed.
  Future<void> deleteDatabase();

  /// Damages the database's file; false where there is no file to damage.
  Future<bool> corruptDatabase();

  /// Deletes the snapshot; false where there is none.
  Future<bool> deleteSnapshot();

  /// A new file outside the storage holding [bytes] (version [v]), for an import; null
  /// where there are no paths.
  Future<String?> newImport(int v, Uint8List bytes);

  /// The bytes staged as [id], for the message of a failure; null when they are gone.
  Future<Uint8List?> readStaged(String id);

  /// Removes what the seed left.
  Future<void> dispose();
}

/// One test a seed, from 1 to [seeds], each over a platform [platform] makes.
void runScenarios(int seeds, Future<ScenarioPlatform> Function() platform) {
  for (var seed = 1; seed <= seeds; seed++) {
    test(
      'seed $seed',
      () async => runSeed(seed, await platform()),
      timeout: const Timeout(Duration(minutes: 3)),
    );
  }
}

Future<void> runSeed(int seed, ScenarioPlatform platform) async {
  final random = Random(seed);
  final files = platform.files;
  final model = Model();
  // A clock ahead of the real one by two minutes a session: what a session left is
  // older than any tab's minute of grace by the next.
  var ahead = Duration.zero;
  DateTime now() => DateTime.now().add(ahead);
  // When each session began, on the disk's clock, and how far ahead the test's clock
  // was then. A staged file is dated on the clock of the session that made it: a
  // staging is as old to the tabs as it really is, and what a session left is two
  // minutes older by the next.
  final eras = <(DateTime, Duration)>[];
  DateTime onClock(DateTime onDisk) {
    var by = Duration.zero;
    for (final (began, ahead) in eras) {
      if (began.isAfter(onDisk)) break;
      by = ahead;
    }
    return onDisk.add(by);
  }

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
        story.add(await betweenSessions(random, platform, model));
      }
      ahead += const Duration(minutes: 2);
      // Begun a moment after the last session's last write, never in its millisecond:
      // a browser dates a file in whole milliseconds, and a staging a killed tab left in
      // the millisecond the next session began was dated on the new session's clock, so
      // it looked a moment old to the open, was kept, and failed the check that nothing
      // is left staged.
      await Future<void>.delayed(const Duration(milliseconds: 2));
      eras.add((DateTime.now(), ahead));
      await runSession(
        random,
        story: story,
        platform: platform,
        model: model,
        now: now,
        stagedClock: onClock,
      );
    }

    // Last: a full repair, and then everything is exactly in sync.
    ahead += const Duration(minutes: 2);
    final opened = await platform.openFirst(now);
    try {
      final backend = await ComposedBackend.open(
        partition: 'files',
        data: files,
        metadata: opened.store,
        now: now,
      );
      try {
        await backend.repaired;
        await opened.store.markRepairNeeded('files');
        final listing = await files.list('')
          ..sort((a, b) => a.key.compareTo(b.key));
        await opened.store.repair('files', Stream.fromIterable(listing));
        await expectInSync(files, opened.store);
        model.outside.clear();
        await verifyKeys(backend, model, model.allowed.keys);
      } finally {
        await backend.dispose();
      }
    } finally {
      // Closed however it ends, as a session's stores are (see runSession).
      await opened.store.close();
    }
  } catch (error) {
    // The seed reproduces it; the story says what led there.
    printOnFailure('seed $seed:\n  ${story.join('\n  ')}');
    rethrow;
  } finally {
    await platform.dispose();
  }
}

/// What happens to the storage while the application is closed. Returns what it did.
Future<String> betweenSessions(
  Random random,
  ScenarioPlatform platform,
  Model model,
) async {
  final files = platform.files;
  final roll = random.nextInt(100);
  if (roll < 12) {
    await platform.deleteDatabase();
    return 'the database was deleted';
  }
  if (roll < 18) {
    if (await platform.corruptDatabase()) return 'the database was corrupted';
    return 'nothing happened while it was closed';
  }
  if (roll < 24) {
    if (await platform.deleteSnapshot()) return 'the snapshot was deleted';
    return 'nothing happened while it was closed';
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
  if (roll < 52) {
    // Files changed from outside to other bytes of the same size (a disk fault, a
    // tool): only a checksum can tell.
    final present = [
      for (final entry in model.allowed.entries)
        if (entry.value.length == 1 &&
            entry.value.single != null &&
            !model.outside.contains(entry.key))
          entry.key,
    ]..shuffle(random);
    final damaged = <String>[];
    for (final key in present.take(1 + random.nextInt(10))) {
      if (await damage(files, model, key, 'the OS damaged its file')) {
        damaged.add(key);
      }
    }
    return '${damaged.length} files damaged';
  }
  return 'nothing happened while it was closed';
}

/// One life of the application, told to [story] as it goes.
Future<void> runSession(
  Random random, {
  required List<String> story,
  required ScenarioPlatform platform,
  required Model model,
  required DateTime Function() now,
  required DateTime Function(DateTime onDisk) stagedClock,
}) async {
  final files = platform.files;
  final began = DateTime.now().toUtc();
  final errors = <(Object, StackTrace)>[];
  final tabCount = random.nextInt(3) == 0 ? 2 : 1;
  final pause = Duration(milliseconds: random.nextInt(3));
  // Every open sweeps the whole partition, beside the callers; half the sessions sweep
  // again at every timed pass, the others rest a day between sweeps.
  final sweepEvery = random.nextBool()
      ? Duration.zero
      : const Duration(days: 1);
  final killAt = random.nextInt(100) < 35
      ? (tab: random.nextInt(tabCount), op: random.nextInt(60))
      : null;
  final short = random.nextInt(100) < 25;
  final tabs = <Tab>[];
  OpenedTab? opened;
  // Everything the session opened, closed however it ends: the backends first, then
  // the stores (on SQLite one process's tabs share one connection: sqflite gives the
  // same one for the same path). A failure that left a connection open would keep a
  // browser from deleting the database afterwards, and the seed would hang there
  // instead of failing.
  final backends = <ComposedBackend>[];
  final stores = <IdbFileMetadataStore>[];
  var killed = 0;
  var ops = 0;
  try {
    for (var t = 0; t < tabCount; t++) {
      final IdbFileMetadataStore store;
      if (t == 0) {
        // The first tab opens the database as the application does (natively: checked,
        // set aside when it is damaged, made again when it is missing).
        opened = await platform.openFirst(now);
        store = opened.store;
      } else {
        store = await platform.openOther(now);
      }
      stores.add(store);
      final data = FaultyDataStore(
        platform.openData(),
        stagedClock: stagedClock,
      );
      final dying = DyingMetadataStore(store);
      final backend = await ComposedBackend.open(
        partition: 'files',
        data: data,
        metadata: dying,
        // Another tab may be in the middle of a write: a minute of grace.
        staleAfter: const Duration(minutes: 1),
        repairPause: pause,
        sweepEvery: sweepEvery,
        now: now,
        onError: (error, stackTrace) => errors.add((error, stackTrace)),
      );
      backends.add(backend);
      tabs.add(Tab('tab $t', store, data, dying, backend));
      if (t == 0) {
        // What the last session left is finished before the backend is used.
        expect(await store.owedOperations('files'), isEmpty, reason: 'owed');
        final left = await files.listStaged();
        expect(
          left,
          isEmpty,
          reason:
              'staged after the open of a session begun at $began: '
              '${[for (final o in left) '${o.id} (${o.size} bytes, ${o.modified})']}; '
              'named by ${await store.keysNamingStaged('files', {for (final o in left) o.id})}; '
              'holding ${[for (final o in left) await _whose(platform, model, o.id)]}; '
              'told: ${[for (final (error, _) in errors) '$error']}',
        );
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
          await operate(random, tab, gate, mine, model, platform);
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
    killed = tabs.where((tab) => tab.dead).length;

    if (!short && killed == 0) {
      for (final tab in tabs) {
        await tab.backend.repaired;
      }
      final state = await tabs.first.store.repairState('files');
      // A repair after a loss is over; a routine sweep may be half way, which is fine.
      expect(
        state.done || state.sweep,
        isTrue,
        reason: 'no repair after a loss is left: $state',
      );
      for (final tab in tabs) {
        await tab.backend.flush();
      }
      await verifySession(tabs.first, files, model);
      // The application writes a snapshot now and then.
      if (random.nextBool()) await opened.writeSnapshot?.call();
    }
  } finally {
    for (final backend in backends) {
      await backend.dispose();
    }
    for (final store in stores) {
      try {
        await store.close();
      } on Object {
        // Closed already, through another tab.
      }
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
  ScenarioPlatform platform,
) async {
  final backend = tab.backend;
  final key = mine[random.nextInt(mine.length)];
  final roll = random.nextInt(100);

  if (roll >= 94 && roll < 97) {
    // A timed pass of the lifecycle: what a process that died left, the oldest
    // records, and the sweep when it is due, beside the callers.
    await backend.reconcile('');
    return;
  }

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
      await expectLanded(tab, key, v, 'write');
    } else if (roll < 31) {
      final v = model.newVersion();
      model.begin(key, v, '${tab.name} stream write');
      final bytes = content(v);
      await backend.writeStream(
        key,
        Stream.fromIterable([bytes.sublist(0, 4), bytes.sublist(4)]),
      );
      model.settle(key, v, '${tab.name} stream write');
      await expectLanded(tab, key, v, 'stream write');
    } else if (roll < 36) {
      final v = model.newVersion();
      final source = await platform.newImport(v, content(v));
      // No paths here (a browser): nothing to import.
      if (source == null) return;
      model.begin(key, v, '${tab.name} import');
      await backend.importFile(key, source, move: random.nextBool());
      model.settle(key, v, '${tab.name} import');
      await expectLanded(tab, key, v, 'import');
    } else if (roll < 56) {
      try {
        model.saw(key, versionOf(await backend.read(key)));
      } on FileNotFoundError {
        model.saw(key, null);
      } on CorruptedFileError {
        // Bytes that are not the record's (damaged from outside): the object went.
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
      await expectLanded(tab, to, v, 'copy');
    } else if (roll < 94) {
      final known = model.of(key);
      if (known.length != 1 || known.single == null) return;
      if (model.outside.contains(key)) return;
      await backend.updateMetadata(key, metadata: {'note': 'changed'});
    } else {
      // A file removed, or damaged, from outside while the application runs.
      if (model.of(key).length != 1) return;
      if (random.nextBool()) {
        await damage(tab.data.inner, model, key, 'damaged while running');
        return;
      }
      await tab.data.inner.delete(key);
      model.changedOutside(key, {null}, 'removed while running');
    }
  });
}

/// An acknowledged write of version [v] at [key] ([what]: a write, an import, a copy):
/// its bytes are at the key the moment it returns, whatever else the tabs are doing.
/// Told with what the record and the staged folder say, to find what removed them.
Future<void> expectLanded(Tab tab, String key, int v, String what) async {
  final landed = await tab.data.inner
      .read(key)
      .then<Uint8List?>((b) => b, onError: (Object _) => null);
  if (landed != null && _same(landed, content(v))) return;
  final entry = await tab.store.entry('files', key);
  fail(
    '$key right after its $what of $v was acknowledged: '
    '${landed == null ? 'no file' : 'version ${versionOf(landed)}'}; '
    'record ${entry?.info.size} bytes naming ${entry?.staged}; staged now '
    '${[for (final o in await tab.data.inner.listStaged()) o.id]}; repair '
    '${await tab.store.repairState('files')}',
  );
}

/// What must hold at the end of a session that ran its course.
Future<void> verifySession(Tab tab, DataStore files, Model model) async {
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
    reason:
        'the total is that of the records '
        '(${records.length} records, the count says ${await store.count('files')}; '
        'repair ${await store.repairState('files')})',
  );
  final onDisk = {
    for (final entry in await files.list('')) entry.key: entry.size,
  };
  for (final key in {...records.keys, ...onDisk.keys}) {
    if (model.outside.contains(key)) continue;
    expect(
      records[key],
      onDisk[key],
      reason:
          '$key: record and file; its history:\n  '
          '${model.history[key]?.join('\n  ')}',
    );
  }
  // A sample of keys: every one the callers work on, and some of the rest.
  final rest = model.allowed.keys.where((k) => !hotKeys.contains(k)).toList()
    ..shuffle(Random(records.length));
  await verifyKeys(
    tab.backend,
    model,
    [...hotKeys, ...rest.take(80)],
    store: store,
    files: files,
  );
}

/// Every key of [keys] reads as [model] allows, and, unless it was changed from
/// outside, a lookup agrees with the read.
Future<void> verifyKeys(
  ComposedBackend backend,
  Model model,
  Iterable<String> keys, {
  IdbFileMetadataStore? store,
  DataStore? files,
}) async {
  for (final key in keys.toList()) {
    int? seen;
    try {
      seen = versionOf(await backend.read(key));
    } on FileNotFoundError {
      seen = null;
    } on CorruptedFileError {
      seen = null;
    }
    if (!model.of(key).contains(seen) && store != null && files != null) {
      // Before the model fails: what is on the disk, and what the record says.
      printOnFailure(
        '$key: on disk ${await files.stat(key)}, recorded '
        '${await store.get('files', key)}, repair '
        '${await store.repairState('files')}',
      );
    }
    model.saw(key, seen);
    if (model.outside.contains(key)) continue;
    final info = await backend.head(key);
    expect(info?.size, seen == null ? null : sizeOf(seen), reason: key);
  }
}

bool _same(List<int> a, List<int> b) {
  if (a.length != b.length) return false;
  for (var i = 0; i < a.length; i++) {
    if (a[i] != b[i]) return false;
  }
  return true;
}

/// Which version the bytes staged as [id] are, and what the model says of it.
Future<String> _whose(ScenarioPlatform platform, Model model, String id) async {
  final bytes = await platform.readStaged(id);
  if (bytes == null || bytes.length < 4) return 'unreadable';
  final v = ByteData.sublistView(bytes).getUint32(0);
  final told = [
    for (final entry in model.history.entries)
      for (final line in entry.value)
        if (line.endsWith(' $v')) '${entry.key}: $line',
  ];
  return 'version $v: $told';
}

/// Changes the file at [key] from outside to another version of the same size, if the
/// model knows one version is there and no other is on its way. A read of it then
/// fails as damaged and the object goes (the record has a checksum), or returns the
/// new bytes (it has none: an import, a record a repair made). Returns whether it did.
Future<bool> damage(
  DataStore files,
  Model model,
  String key,
  String what,
) async {
  final known = model.of(key);
  if (known.length != 1 ||
      known.single == null ||
      model.outside.contains(key)) {
    return false;
  }
  final v = known.single!;
  // The same size (sizeOf is 8 + v % 61), another version, used by nothing else.
  final other = v + 61 * 1000000;
  await files.write(key, content(other));
  model.changedOutside(key, {null, other}, what);
  return true;
}
