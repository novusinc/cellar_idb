import 'dart:convert';
import 'dart:io';

import 'package:cellar/cellar_lowlevel.dart' show setExcludedFromBackup;
import 'package:cellar_idb/src/idb_file_metadata_store.dart';
import 'package:cellar_idb/src/sqlite/guarded_database_factory.dart';
import 'package:cellar_idb/src/sqlite/snapshot_file.dart';
import 'package:cellar_idb/src/sqlite/sqlite_file_inspection.dart';
import 'package:idb_sqflite/idb_sqflite.dart' show getIdbFactorySqflite;
import 'package:meta/meta.dart';
import 'package:sqflite_common/sqlite_api.dart' show DatabaseFactory;

/// What the metadata database is, as far as a change of it must be noticed: this
/// package, the `idb_sqflite` it is pinned to and the layout of the records. When it
/// differs from what the last open wrote down, the file is copied aside before it is
/// opened. **Change it whenever the pin in `pubspec.yaml` moves** (a test fails if the
/// two disagree); the layout's version is taken from [IdbFileMetadataStore].
const String metadataFormat =
    'cellar_idb 0.1; idb_sqflite 47a9657; '
    'schema ${IdbFileMetadataStore.schemaVersion}';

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

  /// The consistency check after the open found something wrong; every partition is
  /// repaired, which puts it right.
  consistencyCheckFailed,

  /// A copy that had been kept long enough, or a quarantined file past its time, was
  /// deleted.
  removedOld,
}

/// A database that was opened.
class OpenedMetadata {
  /// A result.
  OpenedMetadata(
    this.store,
    this.snapshotter,
    this.events, {
    required this.isNew,
  }) {
    store.snapshotSource = snapshotter.read;
    // A database that was just made is empty until its partitions are repaired, and a
    // snapshot of it would replace the one the repairs restore from. So nothing is
    // written until a repair has been begun and none is unfinished. Edge case E22
    // (docs/DESIGN.md, section 12); guarded by "the new database does not replace the
    // snapshot before its records are back".
    var waitingForFirstRepair = isNew;
    snapshotter.holdWhile = () async {
      if (await store.anyRecoveryUnfinished()) return true;
      if (waitingForFirstRepair) {
        if (!await store.anyRepairRecorded()) return true;
        waitingForFirstRepair = false;
      }
      return false;
    };
  }

  /// The store, usable.
  final IdbFileMetadataStore store;

  /// Writes the snapshots a repair restores from, and reads the latest. It does not
  /// write while a repair is unfinished.
  final MetadataSnapshotter snapshotter;

  /// What happened on the way.
  final List<MetadataOpenEvent> events;

  /// Whether the database was made at this open: there was none, or the one there was
  /// could not be used and was set aside. Its records come back by themselves: a
  /// `ComposedBackend` opened on it repairs its partition in the background, from the
  /// files and the latest snapshot.
  final bool isNew;
}

/// What the last open wrote down, beside the database.
class _State {
  _State({
    this.format,
    this.copyMadeAt,
    this.copyLaunches = 0,
    Set<String>? backedUp,
  }) : backedUp = backedUp ?? {};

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
        backedUp: {...?(json['backedUp'] as List<Object?>?)?.cast<String>()},
      );
    } catch (_) {
      return _State();
    }
  }

  String? format;
  DateTime? copyMadeAt;
  int copyLaunches;

  /// The partitions on the database whose objects are backed up.
  final Set<String> backedUp;

  void write(File file) {
    final temp = File('${file.path}.tmp');
    temp.writeAsStringSync(
      jsonEncode({
        'format': format,
        if (backedUp.isNotEmpty) 'backedUp': backedUp.toList(),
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

/// Keeps the database's folder in or out of the device's backups: as [osBackup] says,
/// and without it, backed up when any partition on the database is, since those objects
/// need their records. Which ones are is remembered, so one that is opened late, or not
/// in this run, still counts.
class _Backup {
  _Backup(this._folder, this._osBackup, this._state, this._file, this._mark);

  final String _folder;
  final bool? _osBackup;
  final _State _state;
  final File _file;
  final Future<void> Function(String directory, {required bool excluded}) _mark;

  bool? _excluded;

  /// The marks are set one after the other, so the last one decided is the one left.
  Future<void> _marked = Future.value();

  /// A partition has opened on the database.
  Future<void> partition(String name, {required bool backedUp}) {
    final changed = backedUp
        ? _state.backedUp.add(name)
        : _state.backedUp.remove(name);
    if (changed) _state.write(_file);
    return apply();
  }

  Future<void> apply() {
    final excluded = !(_osBackup ?? _state.backedUp.isNotEmpty);
    if (excluded != _excluded) {
      _excluded = excluded;
      _marked = _marked.then((_) => _mark(_folder, excluded: excluded));
    }
    return _marked;
  }
}

/// The folder of the database [name]'s own in [directory]: its name without the
/// extension.
String _folderOf(String directory, String name) {
  final dot = name.lastIndexOf('.');
  return '$directory/${dot > 0 ? name.substring(0, dot) : '${name}_db'}';
}

/// Moves a database written before it had a folder of its own into [folder], with what
/// goes with it. The database file goes last, so a move cut short is taken up again.
void _moveIn(String directory, String folder, String name) {
  final old = File('$directory/$name');
  if (!old.existsSync() || File('$folder/$name').existsSync()) return;
  Directory(folder).createSync(recursive: true);
  for (final entity in Directory(directory).listSync(followLinks: false)) {
    if (entity is! File) continue;
    final file = entity.uri.pathSegments.last;
    if (file != name && file.startsWith(name)) {
      entity.renameSync('$folder/$file');
    }
  }
  old.renameSync('$folder/$name');
}

/// Opens the metadata database `$name`, in a folder of its own inside [directory]
/// (named as the database, without the extension), on [factory] (the platform's
/// sqflite factory) and **always returns a usable store**, protecting what is in the
/// file as D24 of the plan describes:
///
/// - Before `idb_sqflite` sees the file it is inspected. One it would empty (written
///   by a newer release) or recreate the tables of (bad bookkeeping) or that is not a
///   database is **set aside whole** (`$name.quarantined-<time>`, only the newest
///   kept, for [quarantineKept]) and a new database is made
///   ([OpenedMetadata.isNew]), whose records the backends repair in the background.
/// - The database is opened through a [GuardedDatabaseFactory], so even a file that
///   changed between the inspection and the open is refused, not emptied.
/// - A file at a different [format] from the last open's is **copied aside first**
///   (`$name.before-upgrade`, one copy). It is kept until the store has opened and
///   passed its check on [copyLaunches] later launches and [copyKept] has passed.
/// - After the open the store's [IdbFileMetadataStore.check] runs; a problem marks
///   every partition for a repair.
///
/// A file that cannot be opened twice running is set aside too: the records are
/// repaired from the bytes and the snapshot, and nothing of the bytes is touched.
///
/// **Backups.** The database's folder, with the snapshot and the copies set aside, is
/// backed up when any partition on the database is, and not when every one is told
/// `osBackup: false`. [osBackup] decides instead when given. With the database left out
/// of backups, objects that are backed up come back without their content type, caller
/// metadata and use counts. iOS and macOS only, as for a partition.
/// [markBackup] replaces the system call in a test.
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
  bool? osBackup,
  @visibleForTesting
  Future<void> Function(String directory, {required bool excluded})? markBackup,
}) async {
  final clock = now ?? DateTime.now;
  final folder = _folderOf(directory, name);
  _moveIn(directory, folder, name);
  final path = '$folder/$name';
  final copyPath = '$path.before-upgrade';
  final stateFile = File('$path.state.json');
  final events = <MetadataOpenEvent>[];
  var isNew = false;
  Directory(folder).createSync(recursive: true);
  final state = _State.read(stateFile);

  Future<void> quarantine(MetadataOpenEventKind kind, String why) async {
    final stamp = clock().toUtc().toIso8601String().replaceAll(
      RegExp('[^0-9TZ]'),
      '',
    );
    final target = '$path.quarantined-$stamp';
    // The journal goes with the file. Edge case E29 (docs/DESIGN.md, section 12): a
    // rollback journal left beside the path would be taken by SQLite for the new
    // database's, and rolled back into it. Defence in depth: the look rolls a journal
    // back first (E25), so this moves one only when that could not. No test reaches
    // it alone; "a file set aside leaves no journal beside the new database" checks
    // the outcome.
    for (final suffix in const ['', '-journal', '-wal', '-shm']) {
      final from = File('$path$suffix');
      if (from.existsSync()) from.renameSync('$target$suffix');
    }
    events.add(
      MetadataOpenEvent(kind, 'set aside as $target: $why', path: target),
    );
    isNew = true;
    // Only the newest is kept.
    for (final old in _quarantined(folder, name)) {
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
      isNew = true;
    case SqliteFileState.ok:
      if (state.format != format) {
        // Edge case E28 (docs/DESIGN.md, section 12): the copy aside before the first
        // open after a change of format. After the inspection, which has rolled back
        // any journal (E25), so the copy is of a whole database.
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
    // Once more, for what is transient; then the file is set aside and repaired.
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
    // Every partition is checked against its files again, which also counts its
    // records and puts a wrong total right.
    await store.markAllRepairsNeeded();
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
  for (final old in _quarantined(folder, name)) {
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
  final backup = _Backup(
    folder,
    osBackup,
    state,
    stateFile,
    markBackup ?? setExcludedFromBackup,
  );
  store.onPartitionBackup = backup.partition;
  // A choice that is given holds before any partition opens.
  if (osBackup != null) await backup.apply();
  return OpenedMetadata(
    store,
    MetadataSnapshotter(
      store: store,
      file: File('$path.snapshot.gz'),
      now: clock,
      onError: onError,
    ),
    events,
    isNew: isNew,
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
