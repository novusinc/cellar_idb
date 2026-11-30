import 'dart:async';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';

/// What a [FaultyDataStore] throws when it "dies".
class Killed implements Exception {
  @override
  String toString() => 'Killed';
}

/// A [DataStore] that can die at a chosen step, as a process that is killed does: the
/// step does not happen, and nothing after it does either. What it did before stays on
/// the storage, for the next "process" (another store over the same storage) to find.
class FaultyDataStore implements DataStore {
  /// A store that does what [inner] does until it is told to die.
  FaultyDataStore(this.inner, {this.stagedClock});

  /// The store that does the work.
  final DataStore inner;

  /// The clock the dates of staged objects are given on, when it is not the disk's: a
  /// test whose clock runs ahead of the disk's dates what was staged on it, so that a
  /// staging is as old by the test's clock as it is by the disk's.
  final DateTime Function(DateTime onDisk)? stagedClock;

  /// Die at the next promotion, before it happens.
  bool dieOnPromote = false;

  /// Die at the next delete of an object, before it happens.
  bool dieOnDelete = false;

  /// Die at the next delete of a prefix, before it happens.
  bool dieOnDeletePrefix = false;

  /// Whether it has died: every call throws.
  bool dead = false;

  /// When set, a promotion waits for it before it happens.
  Completer<void>? holdPromote;

  void _alive() {
    if (dead) throw Killed();
  }

  Never _die() {
    dead = true;
    throw Killed();
  }

  @override
  Future<bool> promote(String id, String key) {
    _alive();
    if (dieOnPromote) _die();
    final hold = holdPromote;
    if (hold != null) return hold.future.then((_) => inner.promote(id, key));
    return inner.promote(id, key);
  }

  @override
  Future<void> delete(String key) {
    _alive();
    if (dieOnDelete) _die();
    return inner.delete(key);
  }

  @override
  Future<void> deletePrefix(String prefix) {
    _alive();
    if (dieOnDeletePrefix) _die();
    return inner.deletePrefix(prefix);
  }

  @override
  Future<StagedObject> stage(
    Stream<List<int>> bytes, {
    void Function(int written)? onProgress,
  }) {
    _alive();
    return inner.stage(bytes, onProgress: onProgress);
  }

  @override
  Future<StagedObject> stageBytes(Uint8List bytes) {
    _alive();
    return inner.stageBytes(bytes);
  }

  @override
  Future<StagedObject> stageFile(String path, {bool move = false}) {
    _alive();
    return inner.stageFile(path, move: move);
  }

  @override
  Future<void> discardStaged(String id) {
    _alive();
    return inner.discardStaged(id);
  }

  @override
  Future<void> returnStaged(String id, String path) {
    _alive();
    return inner.returnStaged(id, path);
  }

  @override
  Future<bool> isStaged(String id) {
    _alive();
    return inner.isStaged(id);
  }

  @override
  Future<List<StagedObject>> listStaged() async {
    _alive();
    final listed = await inner.listStaged();
    final clock = stagedClock;
    if (clock == null) return listed;
    return [
      for (final staged in listed)
        StagedObject(
          id: staged.id,
          size: staged.size,
          modified: clock(staged.modified),
        ),
    ];
  }

  @override
  Future<void> write(String key, Uint8List bytes) {
    _alive();
    return inner.write(key, bytes);
  }

  @override
  Future<void> writeStream(
    String key,
    Stream<List<int>> bytes, {
    void Function(int written)? onProgress,
  }) {
    _alive();
    return inner.writeStream(key, bytes, onProgress: onProgress);
  }

  @override
  Stream<List<int>> readStream(String key) {
    _alive();
    return inner.readStream(key);
  }

  @override
  Future<Uint8List> read(String key) {
    _alive();
    return inner.read(key);
  }

  @override
  Future<Uint8List> readRange(
    String key, {
    required int start,
    required int length,
  }) {
    _alive();
    return inner.readRange(key, start: start, length: length);
  }

  @override
  Future<DataEntry?> stat(String key) {
    _alive();
    return inner.stat(key);
  }

  @override
  Future<bool> exists(String key) {
    _alive();
    return inner.exists(key);
  }

  @override
  Future<List<DataEntry>> list(String prefix) {
    _alive();
    return inner.list(prefix);
  }

  @override
  Stream<DataEntry> listInOrder({String prefix = '', String? after}) {
    _alive();
    return inner.listInOrder(prefix: prefix, after: after);
  }

  @override
  Future<void> importFile(String key, String path, {bool move = false}) {
    _alive();
    return inner.importFile(key, path, move: move);
  }

  @override
  Future<MaterializedFile> materialize(String key, {bool exclusive = false}) {
    _alive();
    return inner.materialize(key, exclusive: exclusive);
  }

  @override
  Future<void> sweepLeftovers({
    Duration olderThan = const Duration(minutes: 1),
  }) {
    _alive();
    return inner.sweepLeftovers(olderThan: olderThan);
  }

  @override
  Future<void> dispose() => inner.dispose();
}
