import 'dart:convert';
import 'dart:io';

import 'package:cellar_idb/src/idb_file_metadata_store.dart';
import 'package:cellar/cellar_lowlevel.dart' show DataEntry, RebuildReport;
import 'package:cellar_idb/src/sqlite/guarded_database_factory.dart';
import 'package:cellar_idb/src/sqlite/snapshot_file.dart';
import 'package:cellar_idb/src/sqlite/sqlite_file_inspection.dart';
import 'package:idb_sqflite/idb_sqflite.dart' show getIdbFactorySqflite;
import 'package:sqflite_common/sqlite_api.dart' show DatabaseFactory;

/// What the metadata database is, as far as a change of it must be noticed: this
/// package, the `idb_sqflite` it is pinned to and the layout of the records. When it
/// differs from what the last open wrote down, the file is copied aside before it is
/// opened. **Change it whenever the pin in `pubspec.yaml` moves** (a test fails if the
/// two disagree).
const String metadataFormat = 'cellar_idb 0.1; idb_sqflite a4f7421; schema 1';

/// Something that happened while the database was opened, which the application may
/// want to log or show.
class MetadataOpenEvent {
  /// An event of [kind], described by [message].
  const MetadataOpenEvent(this.kind, this.message, {this.path});

  /// What happened.
  final MetadataOpenEventKind kind;

  /// What happened, in a sentence.
  final String message;

  /// The file the event is about, when there is one.
  final String? path;

  @override
  String toString() => 'MetadataOpenEvent($kind: $message)';
}

/// The things that can happen while the database is opened.
enum MetadataOpenEventKind {
  /// There was no database: a new one was made.
  created,

  /// The file was written by a newer `idb_sqflite`; it was set aside, whole, and a new
  /// database was made.
  quarantinedNewer,

  /// The file's bookkeeping was not what `idb_sqflite` wrote; it was set aside and a
  /// new database was made.
  quarantinedBadBookkeeping,

  /// The file was not a database; it was set aside and a new database was made.
  quarantinedNotADatabase,

  /// The file could not be opened twice running; it was set aside and a new database
  /// was made.
  quarantinedUnopenable,

  /// The file was copied aside before the first open after a change of
  /// [metadataFormat].
  copiedBeforeUpgrade,

  /// The consistency check after the open found something wrong; a rebuild puts it
  /// right.
  consistencyCheckFailed,

  /// A copy that had been kept long enough, or a quarantined file past its time, was
  /// deleted.
  removedOld,
}

/// A database that was opened, and what the application must do next.
class OpenedMetadata {
  /// A result.
  OpenedMetadata(
    this.store,
    this.snapshotter,
    this.events, {
    required bool needsRebuild,
  }) : _needsRebuild = needsRebuild {
    snapshotter.paused = needsRebuild;
    store.snapshotSource = snapshotter.read;
  }

  /// The store, usable.
  final IdbFileMetadataStore store;

  /// Writes the snapshots a later rebuild restores from, and reads the latest. It does
  /// not write while a rebuild is pending.
  final MetadataSnapshotter snapshotter;

  /// What happened on the way.
  final List<MetadataOpenEvent> events;

  bool _needsRebuild;

  /// Whether the records may not match the bytes: the database is new or was replaced,
  /// or its check failed. Call [rebuild] with each partition's listing.
  bool get needsRebuild => _needsRebuild;

  /// Brings the records of every partition in [listings] into line with its bytes
  /// (each value gives that partition's data listing), restoring from the snapshot
  /// what the bytes do not say, and then lets snapshots be written again.
  Future<Map<String, RebuildReport>> rebuild(
    Map<String, Stream<DataEntry> Function()> listings,
  ) async {
    final reports = <String, RebuildReport>{};
    for (final entry in listings.entries) {
      reports[entry.key] = await store.rebuild(entry.key, entry.value());
    }
    // A total changes with its record, so one that is wrong is damage, which only a
    // count of the records puts right.
    if ((await store.check()).isNotEmpty) {
      for (final partition in listings.keys) {
        await store.recountTotals(partition);
      }
    }
    _needsRebuild = false;
    snapshotter.paused = false;
    return reports;
  }
}

/// What the last open wrote down, beside the database.
class _State {
  _State({this.format, this.copyMadeAt, this.copyLaunches = 0});

  factory _State.read(File file) {
    try {
      final json = jsonDecode(file.readAsStringSync()) as Map<String, Object?>;
      final copy = json['copy'] as Map<String, Object?>?;
      return _State(
        format: json['format'] as String?,
        copyMadeAt: copy == null
            ? null
            : DateTime.parse(copy['madeAt']! as String),
        copyLaunches: copy == null ? 0 : copy['launches']! as int,
      );
    } catch (_) {
      return _State();
    }
  }

  String? format;
  DateTime? copyMadeAt;
  int copyLaunches;

  void write(File file) {
    final temp = File('${file.path}.tmp');
    temp.writeAsStringSync(
      jsonEncode({
        'format': format,
        if (copyMadeAt != null)
          'copy': {
            'madeAt': copyMadeAt!.toUtc().toIso8601String(),
            'launches': copyLaunches,
          },
      }),
      flush: true,
    );
    temp.renameSync(file.path);
  }
}

/// Opens the metadata database at `$directory/$name` on [factory] (the platform's
/// sqflite factory) and **always returns a usable store**, protecting what is in the
/// file as D24 of the plan describes:
///
/// - Before `idb_sqflite` sees the file it is inspected. One it would empty (written
///   by a newer release) or recreate the tables of (bad bookkeeping) or that is not a
///   database is **set aside whole** (`$name.quarantined-<time>`, only the newest
///   kept, for [quarantineKept]) and a new database is made, with
///   [OpenedMetadata.needsRebuild] set.
/// - The database is opened through a [GuardedDatabaseFactory], so even a file that
///   changed between the inspection and the open is refused, not emptied.
/// - A file at a different [format] from the last open's is **copied aside first**
///   (`$name.before-upgrade`, one copy). It is kept until the store has opened and
///   passed its check on [copyLaunches] later launches and [copyKept] has passed.
/// - After the open the store's [IdbFileMetadataStore.check] runs; a problem sets
///   [OpenedMetadata.needsRebuild].
///
/// A file that cannot be opened twice running is set aside too: the records are
/// rebuilt from the bytes and the snapshot, and nothing of the bytes is touched.
Future<OpenedMetadata> openSqliteMetadataStore({
  required DatabaseFactory factory,
  required String directory,
  String name = 'cellar_metadata.db',
  String format = metadataFormat,
  DateTime Function()? now,
  Duration useWindow = const Duration(minutes: 1),
  Duration copyKept = const Duration(days: 7),
  int copyLaunches = 3,
  Duration quarantineKept = const Duration(days: 30),
  void Function(Object error, StackTrace stackTrace)? onError,
}) async {
  final clock = now ?? DateTime.now;
  final path = '$directory/$name';
  final copyPath = '$path.before-upgrade';
  final stateFile = File('$path.state.json');
  final events = <MetadataOpenEvent>[];
  var needsRebuild = false;
  Directory(directory).createSync(recursive: true);
  final state = _State.read(stateFile);

  Future<void> quarantine(MetadataOpenEventKind kind, String why) async {
    final stamp = clock().toUtc().toIso8601String().replaceAll(
      RegExp('[^0-9TZ]'),
      '',
    );
    final target = '$path.quarantined-$stamp';
    for (final suffix in const ['', '-journal', '-wal', '-shm']) {
      final from = File('$path$suffix');
      if (from.existsSync()) from.renameSync('$target$suffix');
    }
    events.add(
      MetadataOpenEvent(kind, 'set aside as $target: $why', path: target),
    );
    needsRebuild = true;
    // Only the newest is kept.
    for (final old in _quarantined(directory, name)) {
      if (old.path != target) {
        old.deleteSync();
        events.add(
          MetadataOpenEvent(
            MetadataOpenEventKind.removedOld,
            'an older quarantined file',
            path: old.path,
          ),
        );
      }
    }
  }

  final found = await inspectSqliteFile(factory, path);
  switch (found.state) {
    case SqliteFileState.missing:
      events.add(
        const MetadataOpenEvent(
          MetadataOpenEventKind.created,
          'a new database',
        ),
      );
      needsRebuild = true;
    case SqliteFileState.ok:
      if (state.format != format) {
        File(path).copySync(copyPath);
        state
          ..copyMadeAt = clock()
          ..copyLaunches = 0;
        events.add(
          MetadataOpenEvent(
            MetadataOpenEventKind.copiedBeforeUpgrade,
            'format ${state.format ?? 'unknown'} to $format',
            path: copyPath,
          ),
        );
      }
    case SqliteFileState.newerThanKnown:
      await quarantine(
        MetadataOpenEventKind.quarantinedNewer,
        found.detail ?? '',
      );
    case SqliteFileState.badBookkeeping:
      await quarantine(
        MetadataOpenEventKind.quarantinedBadBookkeeping,
        found.detail ?? '',
      );
    case SqliteFileState.notADatabase:
      await quarantine(
        MetadataOpenEventKind.quarantinedNotADatabase,
        found.detail ?? '',
      );
  }

  Future<IdbFileMetadataStore> open() => IdbFileMetadataStore.open(
    getIdbFactorySqflite(GuardedDatabaseFactory(factory)),
    path,
    now: clock,
    useWindow: useWindow,
    onError: onError,
  );

  IdbFileMetadataStore store;
  try {
    store = await open();
  } catch (_) {
    // Once more, for what is transient; then the file is set aside and rebuilt.
    await Future<void>.delayed(const Duration(milliseconds: 200));
    try {
      store = await open();
    } catch (second) {
      await quarantine(MetadataOpenEventKind.quarantinedUnopenable, '$second');
      store = await open();
    }
  }

  final problems = await store.check();
  if (problems.isNotEmpty) {
    needsRebuild = true;
    events.add(
      MetadataOpenEvent(
        MetadataOpenEventKind.consistencyCheckFailed,
        problems.join('; '),
      ),
    );
  } else if (state.copyMadeAt != null && state.format == format) {
    // A launch after the one that made the copy, and the store is sound.
    state.copyLaunches++;
  }

  // The copy has done its job once enough launches and enough time have passed.
  final madeAt = state.copyMadeAt;
  if (madeAt != null &&
      state.copyLaunches >= copyLaunches &&
      clock().difference(madeAt) >= copyKept) {
    final copy = File(copyPath);
    if (copy.existsSync()) copy.deleteSync();
    state
      ..copyMadeAt = null
      ..copyLaunches = 0;
    events.add(
      MetadataOpenEvent(
        MetadataOpenEventKind.removedOld,
        'the copy from before the upgrade',
        path: copyPath,
      ),
    );
  }
  // A quarantined file is kept for a time and not for ever.
  for (final old in _quarantined(directory, name)) {
    if (clock().difference(old.lastModifiedSync()) >= quarantineKept) {
      old.deleteSync();
      events.add(
        MetadataOpenEvent(
          MetadataOpenEventKind.removedOld,
          'a quarantined file past ${quarantineKept.inDays} days',
          path: old.path,
        ),
      );
    }
  }

  state.format = format;
  state.write(stateFile);
  return OpenedMetadata(
    store,
    MetadataSnapshotter(
      store: store,
      file: File('$path.snapshot.gz'),
      now: clock,
      onError: onError,
    ),
    events,
    needsRebuild: needsRebuild,
  );
}

/// The quarantined database files beside [name] in [directory], without their
/// journals.
List<File> _quarantined(String directory, String name) => [
  for (final entity in Directory(directory).listSync())
    if (entity is File &&
        entity.uri.pathSegments.last.startsWith('$name.quarantined-') &&
        !entity.path.endsWith('-journal') &&
        !entity.path.endsWith('-wal') &&
        !entity.path.endsWith('-shm'))
      entity,
];
