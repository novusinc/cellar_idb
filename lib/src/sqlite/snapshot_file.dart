import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'package:cellar_idb/src/idb_file_metadata_store.dart';
import 'package:cellar_idb/src/snapshot_lookup.dart';

/// The layout of a snapshot file, so that a later one can tell an earlier one apart.
const int snapshotFormat = 1;

/// A snapshot of every record of an [IdbFileMetadataStore]: a gzipped file of one JSON
/// object per line, a header first, written whole and renamed into place so that what
/// is on disk is always a complete one. It is JSON and not the database's own format,
/// so it does not depend on `idb_sqflite`, and the same on every platform.
///
/// It is the other copy of what is not in the bytes (content types, the caller's
/// metadata, use counts): when the database is lost, a repair takes those from it
/// for every file whose record is gone. Measured: 54 KiB for 2,000 entries and 537 KiB
/// for 20,000.
class MetadataSnapshotter {
  /// A snapshotter of [store] into [file]. [interval] is how old the file may get
  /// before [maybeWrite] writes another one.
  MetadataSnapshotter({
    required this.store,
    required this.file,
    DateTime Function()? now,
    this.interval = const Duration(hours: 1),
    this.onError,
  }) : _now = now ?? DateTime.now;

  /// The store that is copied.
  final IdbFileMetadataStore store;

  /// Where the snapshot is kept.
  final File file;

  /// The most often [maybeWrite] writes.
  final Duration interval;

  /// Told of a write that failed, which never reaches the caller of [maybeWrite].
  final void Function(Object error, StackTrace stackTrace)? onError;

  /// While it answers true nothing is written: the database is new, or was replaced,
  /// and its records are not all back, so a snapshot of it would replace the good one
  /// with a poorer one.
  Future<bool> Function()? holdWhile;

  final DateTime Function() _now;
  DateTime? _lastWritten;
  Future<void> _writing = Future.value();

  /// Writes a snapshot if there is none yet or the last one is [interval] old. Safe to
  /// call often (on a timer, and when the application pauses). Never throws.
  Future<bool> maybeWrite() async {
    final last = _lastWritten ?? _fileTime();
    if (last != null && _now().difference(last) < interval) return false;
    try {
      if (await holdWhile?.call() ?? false) return false;
      await writeNow();
      return true;
    } catch (error, stackTrace) {
      onError?.call(error, stackTrace);
      return false;
    }
  }

  /// Writes a snapshot now. One at a time: a second call waits for the one running.
  Future<void> writeNow() {
    final previous = _writing;
    final next = previous.catchError((Object _) {}).then((_) async {
      if (await holdWhile?.call() ?? false) {
        throw StateError('the records are not all repaired yet');
      }
      await _write();
    });
    _writing = next;
    return next;
  }

  DateTime? _fileTime() {
    try {
      return file.statSync().type == FileSystemEntityType.notFound
          ? null
          : file.lastModifiedSync();
    } catch (_) {
      return null;
    }
  }

  Future<void> _write() async {
    final taken = _now();
    final temp = File('${file.path}.tmp-${Random().nextInt(1 << 31)}');
    file.parent.createSync(recursive: true);
    try {
      final lines = _lines(taken);
      final sink = temp.openWrite();
      try {
        await sink.addStream(
          lines.transform(utf8.encoder).transform(gzip.encoder),
        );
        await sink.flush();
      } finally {
        await sink.close();
      }
      // A rename puts the whole file in place or leaves the previous one.
      temp.renameSync(file.path);
      _lastWritten = taken;
    } catch (_) {
      if (temp.existsSync()) temp.deleteSync();
      rethrow;
    }
  }

  Stream<String> _lines(DateTime taken) async* {
    yield '${jsonEncode({'snapshot': snapshotFormat, 'takenAt': taken.toUtc().toIso8601String(), 'schema': IdbFileMetadataStore.schemaVersion})}\n';
    await for (final page in store.exportRecords()) {
      for (final record in page) {
        yield '${jsonEncode(record)}\n';
      }
    }
  }

  /// The snapshot on disk, or null when there is none or it cannot be read. An
  /// unreadable one is never an error: a repair without it loses only what the
  /// bytes do not hold.
  Future<SnapshotLookup?> read() async {
    try {
      if (!file.existsSync()) return null;
      final byKey = <String, SnapshotRecord>{};
      var first = true;
      await for (final line
          in file
              .openRead()
              .transform(gzip.decoder)
              .transform(utf8.decoder)
              .transform(const LineSplitter())) {
        if (line.isEmpty) continue;
        final json = jsonDecode(line) as Map<String, Object?>;
        if (first) {
          first = false;
          if (json['snapshot'] != snapshotFormat) return null;
          continue;
        }
        final record = SnapshotRecord(
          partition: json['partition']! as String,
          key: json['key']! as String,
          size: json['size']! as int,
          contentType: json['contentType'] as String?,
          metadata: {
            for (final entry
                in ((json['metadata'] as Map?) ?? const {}).entries)
              entry.key as String: entry.value as String,
          },
          lastAccessed: json['lastAccessed'] as int?,
          accessCount: (json['accessCount'] as int?) ?? 0,
          lastModified: json['lastModified'] as int?,
          checksum: json['checksum'] as int?,
        );
        byKey['${record.partition}\u0000${record.key}'] = record;
      }
      return _FileSnapshot(byKey);
    } catch (error, stackTrace) {
      onError?.call(error, stackTrace);
      return null;
    }
  }
}

class _FileSnapshot implements SnapshotLookup {
  _FileSnapshot(this._records);

  final Map<String, SnapshotRecord> _records;

  @override
  SnapshotRecord? recordOf(String partition, String key) =>
      _records['$partition\u0000$key'];
}
