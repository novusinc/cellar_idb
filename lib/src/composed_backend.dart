import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:cellar/cellar.dart' show EvictionOrder, validateKey;
import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/src/checksum.dart';
import 'package:cellar_idb/src/journal.dart';
import 'package:cellar_idb/src/repair_lock.dart';

/// The cellar keys that carry the use of an object in its metadata: they are the
/// store's fields, and a copy of an object does not carry them.
const List<String> _useKeys = ['cellar.accessedAt', 'cellar.accessCount'];

/// A [StorageBackend] for **one partition** whose bytes are in a [DataStore] (files, or
/// the browser's OPFS) and whose records, one per object, are in a
/// [JournaledMetadataStore].
///
/// **A file and its record are kept in sync by the database, not by comparing them.**
/// A file write and a database commit cannot be one atomic step, so the database, which
/// is transactional, is also the journal of what the files owe it:
///
/// 1. New bytes are **staged**: they are in the data store, at no key and in no listing.
/// 2. **One transaction** writes the record, the partition's total and a note that the
///    key's file is owed. A delete removes the record and writes the same note.
/// 3. The file is made to match the record as it is now (the staged bytes are
///    renamed over the key, or the file is deleted) and the note is cleared.
///
/// A process killed after step 2 leaves the note, and [open] does step 3 before the
/// backend is used. One killed before step 2 leaves staged bytes that no record names,
/// which [open] discards. So once [open] has returned, every record has its file and
/// every file has its record, whatever killed the last process, and nothing ever lists
/// the partition to find out. Step 3 is "make the file match the record", never "do
/// what was asked then", so repeating it, or doing a stale one late, undoes nothing.
///
/// What this does not cover is the world outside the cache: files removed by the OS or
/// by hand, and a database that was lost. A read that finds no file for a record drops
/// the record (`onLost`); [reconcile] looks at a few records each pass; and `repair`
/// on the store recreates the records from a listing when the database is new.
///
/// - **`head`, `exists` and `list` come from the database** and read no body. Bytes
///   stream from the data store and never pass through the database.
/// - **It is a [UsageSource]:** how many bytes the partition holds is a read of one row,
///   and the objects to evict first are an index scan.
/// - **A read notes a use** in the store, which throttles it and never fails the read.
///
/// **Order.** The file operations of one backend run one at a time, in the order they
/// were asked for, each reading the record afresh. Two operations on one key made
/// through *two* backends over the same stores (two tabs) are the caller's to serialize,
/// as cellar's `StorageBackend` contract says of any backend.
///
/// **Ownership.** It does not own its stores: whoever made them closes them.
class ComposedBackend
    with DisposeGuard
    implements
        StorageBackend,
        ImportableBackend,
        MetadataPatchableBackend,
        UsageSource {
  ComposedBackend._({
    required this.partition,
    required this._data,
    required this._metadata,
    required this.keyPrefix,
    required this._staleAfter,
    required this._repairPause,
    required this._repairLock,
    required this._sweepEvery,
    required this._now,
    required this._checkEveryRead,
    this._onError,
    this._onLost,
    this._onRepaired,
  });

  /// Opens a backend for [partition], keeping bytes in [data] and records in
  /// [metadata], and **finishes what an earlier process left unfinished** before it
  /// returns: the file operations the journal still owes, and staged bytes that no
  /// record names.
  ///
  /// [keyPrefix] is the prefix of every key of the partition, as `Cellar` writes it
  /// (`user/u1/`, or empty): a question about exactly that prefix is the whole
  /// partition.
  ///
  /// [staleAfter] is how old a note or a staged object must be before this backend
  /// takes it for one that nobody is working on. Zero, the default, is right when one
  /// process owns the stores (a phone, a desktop): at open, everything left over is
  /// dead. Where another tab may be in the middle of a write, give it a minute.
  ///
  /// [repairLock] keeps the partition's repair to one runner across whatever shares the
  /// database ([defaultRepairLock]: Web Locks in a browser, the process elsewhere; a
  /// `FileRepairLock` for a desktop application that may run twice). See [RepairLock]
  /// for what depends on it (the work is not done twice) and what does not (any record
  /// or file).
  ///
  /// **A repair, when the database is new.** If the partition's records were never
  /// checked against its files in this database (it was lost and made again), a
  /// repair starts **in the background**: `open` does not wait for it, and the backend
  /// is usable at once, because a lookup of an object whose record is not back yet
  /// finds its file and makes the record there and then. The repair works in short
  /// pages (a lookup made meanwhile waits about a hundredth of a second), with
  /// [repairPause] between them if the application wants it slower still, remembers
  /// how far it got, and takes up from there the next time the application runs.
  /// [repaired] completes when it is done, and [onRepaired] is told.
  ///
  /// **A sweep at every open, when it is not.** Files removed or added from outside are
  /// found by a sweep: the same walk as a repair, of the whole partition. With
  /// [checkOnOpen], the default, `open` looks at the [reconcileSample] oldest records
  /// before it returns (a purge of a cache folder takes those first), and then sweeps
  /// the whole partition in the background ([checked]), with [repairPause] between its
  /// pages: the backend is used meanwhile, and nothing waits for it. Its cost is a
  /// listing of every file, however recently the last sweep ran: measured on a Mac for 50,000
  /// files, 5.6 s laid out a folder a file and 0.9 s one name a file
  /// (`tool/bench_key_layout.dart`). A timed pass ([reconcile]) takes up
  /// a sweep the application closed in the middle of, and begins one when the last
  /// finished more than [sweepEvery] ago, for an application left open for days.
  ///
  /// **A checksum in each record.** A write sums its bytes (CRC-32) as they are staged,
  /// and a whole read (`read`, `readStream`, the source of a `copy`) is checked
  /// against it, once an object a session; with [checkEveryRead], at every whole read.
  /// Bytes that are not the record's (a file torn by a power cut, or changed from
  /// outside, even to the same size) throw a `CorruptedFileError`, and the object goes.
  ///
  /// [onError] is told of what failed without failing a caller. [onLost] is told of a
  /// record that was dropped because its file was gone, or its bytes damaged.
  static Future<ComposedBackend> open({
    required String partition,
    required DataStore data,
    required JournaledMetadataStore metadata,
    String keyPrefix = '',
    Duration staleAfter = Duration.zero,
    Duration repairPause = Duration.zero,
    RepairLock? repairLock,
    Duration sweepEvery = const Duration(days: 1),
    bool checkOnOpen = true,
    bool checkEveryRead = false,
    DateTime Function()? now,
    void Function(Object error, StackTrace stackTrace)? onError,
    void Function(String key)? onLost,
    void Function(RepairReport report)? onRepaired,
  }) async {
    // Before anything is written: the records go where the objects do, in or out of
    // the device's backups.
    await metadata.followBackupOf(data);
    final backend = ComposedBackend._(
      partition: partition,
      data: data,
      metadata: metadata,
      keyPrefix: keyPrefix,
      staleAfter: staleAfter,
      repairPause: repairPause,
      repairLock: repairLock ?? defaultRepairLock(),
      sweepEvery: sweepEvery,
      now: now ?? DateTime.now,
      checkEveryRead: checkEveryRead,
      onError: onError,
      onLost: onLost,
      onRepaired: onRepaired,
    );
    await backend.recover(olderThan: staleAfter);
    final state = await metadata.repairState(partition);
    if (!state.done && !state.sweep) {
      // A repair after a loss: at once, and all of it.
      backend._recoveryPending = true;
      backend._startRepair();
    } else if (checkOnOpen) {
      await backend._checkOldest();
      backend._checking = backend._sweep(atOpen: true);
    }
    return backend;
  }

  /// The partition whose records this backend reads and writes.
  final String partition;

  /// The prefix every key of the partition begins with.
  final String keyPrefix;

  final DataStore _data;
  final JournaledMetadataStore _metadata;
  final Duration _staleAfter;
  final Duration _repairPause;
  final RepairLock _repairLock;
  final Duration _sweepEvery;
  final DateTime Function() _now;
  final void Function(Object error, StackTrace stackTrace)? _onError;
  final void Function(String key)? _onLost;
  final void Function(RepairReport report)? _onRepaired;

  // ── A repair in the background ────────────────────────────────────────────

  /// Whether the partition's records are still being brought back after a loss (a
  /// repair, not a routine sweep): a lookup that finds none looks for the file.
  bool _recoveryPending = false;
  Future<RepairReport?>? _repairing;

  /// The sidecars of `FileSystemBackend` the repairs have listed, and the first of them
  /// (edge case E41, `docs/DESIGN.md` section 12). Told of once, when a listing ends.
  int _sidecars = 0;
  String? _sidecarExample;
  bool _sidecarsReported = false;

  /// Completes when the repair, or the sweep, that is running here has finished, with
  /// what it did; at once, with null, when none is running here. One that fails, is
  /// stopped by [dispose], or is run by another tab or process, completes with null,
  /// and is taken up again at the next open or timed pass.
  ///
  /// It waits for a sweep the open or a timed pass has asked for too, though it has not
  /// begun its repair yet (it reads where the last one stood first, and marks the
  /// partition). Edge case E39 (docs/DESIGN.md, section 12): it returned at once in that
  /// moment, and a caller that waited for the sweep then read the records and the totals
  /// while it was dropping a record between the two. Found by a scenario seed; guarded
  /// by "repaired waits for a sweep a timed pass asked for, though its repair has not
  /// begun".
  Future<RepairReport?> get repaired async {
    final running = await _repairing;
    final asked = await _checking;
    return running ?? asked;
  }

  /// How many times one start of the repair begins again after being marked needed
  /// while it ran, before it leaves the rest to the next pass.
  static const int _repairRestarts = 3;

  /// Completes when this backend is disposed: a wait for the lock ends then.
  final Completer<void> _gone = Completer<void>();

  /// The name of the partition's lock: its database and itself.
  String get _lockName => 'cellar_idb:${_metadata.databaseName}:$partition';

  /// Starts the partition's repair in the background, all of it (after a loss, or a
  /// sweep), or does nothing when one runs here.
  void _startRepair() {
    if (_repairing != null || isDisposed) return;
    _repairing = () async {
      try {
        for (var run = 0; run <= _repairRestarts && !isDisposed; run++) {
          var state = await _metadata.repairState(partition);
          _recoveryPending = !state.done && !state.sweep;
          if (state.done) return _finished(state);
          // One runner across tabs and processes (RepairLock: the work is not done
          // twice; no record depends on it).
          final ran = await _repairLock.run(
            _lockName,
            until: _gone.future,
            () async {
              // Done once the files it found damaged are gone too.
              final settling = <Future<void>>[];
              await _metadata.repairFrom(
                partition,
                // Listed when the store asks, from where the repair stopped: after the
                // repair it is for was marked (edge case E14), and only what is left.
                _listNoticingSidecars,
                pause: _repairPause,
                stop: () => isDisposed,
                onDamaged: (key, note) =>
                    settling.add(_settleDamaged(key, note)),
              );
              await Future.wait(settling);
              _reportSidecars();
              return true;
            },
          );
          // Disposed while it waited for another tab or process to let go.
          if (ran == null) return null;
          state = await _metadata.repairState(partition);
          _recoveryPending = !state.done && !state.sweep;
          if (state.done) return _finished(state);
          if (isDisposed) return null;
          // Marked needed again while it ran (edge case E14): again, with a new
          // listing, since the old one may be from before the mark.
        }
        return null;
      } catch (error, stackTrace) {
        // It stays pending: the next timed pass, or the next open, takes it up.
        _onError?.call(error, stackTrace);
        return null;
      } finally {
        _repairing = null;
      }
    }();
  }

  /// The files in the order of the keys, as the repair asks, looking at each one that
  /// could be a sidecar of `FileSystemBackend` as it passes (edge case E41).
  Stream<DataEntry> _listNoticingSidecars(String? after) async* {
    await for (final entry in _data.listInOrder(after: after)) {
      if (entry.key.endsWith(_sidecarSuffix)) await _noticeSidecar(entry);
      yield entry;
    }
  }

  static const String _sidecarSuffix = '.meta.json';

  /// Counts [entry] when it is a sidecar: a small file named for an object beside it, whose
  /// JSON records that object's size and modification time, as `FileSystemBackend` writes
  /// them. A key that only ends in `.meta.json` (it is a valid key of this backend) is not.
  Future<void> _noticeSidecar(DataEntry entry) async {
    if (entry.size > 64 * 1024) return;
    final body = entry.key.substring(
      0,
      entry.key.length - _sidecarSuffix.length,
    );
    try {
      if (body.isEmpty || !await _data.exists(body)) return;
      final json = jsonDecode(utf8.decode(await _data.read(entry.key)));
      if (json is! Map ||
          json['size'] is! int ||
          json['bodyModified'] is! int) {
        return;
      }
    } on Object {
      return; // not JSON, or gone since the listing: not a sidecar
    }
    _sidecars++;
    _sidecarExample ??= entry.key;
  }

  /// Says, once, that the files listed held sidecars of `FileSystemBackend`.
  void _reportSidecars() {
    final example = _sidecarExample;
    if (_sidecarsReported || example == null) return;
    _sidecarsReported = true;
    _onError?.call(
      LegacySidecarsFound(
        partition: partition,
        count: _sidecars,
        example: example,
      ),
      StackTrace.current,
    );
  }

  /// A repair dropped the record of [key] as damaged (its file's size is not the one
  /// summed, edge case E38) and wrote [note]: the file goes now, through the journal
  /// (an open does it after a crash), and `onLost` is told.
  Future<void> _settleDamaged(String key, int note) async {
    _sums.remove(key);
    _onLost?.call(key);
    try {
      await _afterCommit(key: key, note: note);
    } catch (error, stackTrace) {
      // The note stays owed: the next open settles it.
      _onError?.call(error, stackTrace);
    }
  }

  RepairReport _finished(RepairState state) {
    _recoveryPending = false;
    _onRepaired?.call(state.soFar);
    return state.soFar;
  }

  /// Runs the routine sweep, all of it: [atOpen], always; at a timed pass, when the
  /// last finished more than [_sweepEvery] ago (the time decides only when to look
  /// again, never what is found). One the application closed in the middle of goes on
  /// from where it stopped either way. Edge case E31 (docs/DESIGN.md, section 12): a
  /// sample of records never finds files removed here and there. Never throws.
  Future<RepairReport?> _sweep({required bool atOpen}) async {
    try {
      final state = await _metadata.repairState(partition);
      if (state.done) {
        final last = state.doneAt;
        final rested = last != null && _now().difference(last) < _sweepEvery;
        if (!atOpen && rested) return null;
        await _metadata.startSweep(partition);
      }
      _startRepair();
      return await _repairing;
    } catch (error, stackTrace) {
      _onError?.call(error, stackTrace);
      return null;
    }
  }

  @override
  String get disposeLabel => 'ComposedBackend($partition)';

  // ── The file side: one operation at a time ─────────────────────────────────

  /// The end of the queue of file operations.
  Future<void> _queue = Future.value();

  /// The keys, and prefixes, with a file operation waiting or running, and how many.
  final Map<String, int> _busyKeys = {};
  final List<String> _busyPrefixes = [];

  /// Keys whose file operation failed (a disk error), with the notes that are still
  /// owed for them: their record is committed, so the next read tries again first.
  /// Edge case E5 (docs/DESIGN.md, section 12); guarded by "a promotion that fails is
  /// done again by the next read".
  final Map<String, List<int>> _unsettled = {};

  /// The checksum this backend last knew for each key it wrote or looked up lately
  /// (null: the record has none), so that a whole read is checked without reading the
  /// record, and whether the bytes at the key were checked already (or written) by this
  /// backend. Only a hint: another tab may have written the key since, so a read that
  /// disagrees with it reads the record again before anything is decided ([_check]).
  /// The [_knownSums] keys used last, the oldest forgotten first.
  final Map<String, ({int? checksum, bool checked})> _sums = {};
  static const int _knownSums = 4096;

  /// Whether every whole read is checked, not only the first of each object since this
  /// backend opened (see [_isChecked]).
  final bool _checkEveryRead;

  /// Notes [checksum] as the record's, and whether this backend has [checked] the
  /// bytes at the key against it. A checksum other than the one known means the key
  /// was written elsewhere since, so its bytes are no longer the ones checked.
  void _know(String key, int? checksum, {bool checked = false}) {
    final before = _sums.remove(key);
    final still =
        before != null && before.checksum == checksum && before.checked;
    _sums[key] = (checksum: checksum, checked: checked || still);
    if (_sums.length > _knownSums) _sums.remove(_sums.keys.first);
  }

  /// Whether a whole read of [key] can skip the check: its bytes were checked, or
  /// written, by this backend since it opened, and it knows of no write elsewhere.
  ///
  /// What a check finds is damage done while nothing was looking: a file torn by a
  /// power cut, which only shows after a restart, or changed from outside. Checked once
  /// an object a session, the cost is paid once (about 0.9 ms a MB here: 1 MB read in
  /// 1.6 ms rather than 0.7) and not at every read of an image the screen shows again;
  /// what it misses is a change from outside after the first read of a session, found
  /// at the first read of the next. With `checkEveryRead`, every whole read is checked.
  bool _isChecked(String key) =>
      !_checkEveryRead && (_sums[key]?.checked ?? false);

  /// The staged objects this backend is in the middle of committing: never swept.
  /// Edge case E7 (docs/DESIGN.md, section 12): `reconcile` runs `recover` while writes
  /// are in flight, and must not discard bytes that are staged and about to be
  /// committed, however long the commit is in coming. Guarded by "leaves alone bytes
  /// that are staged and waiting for their commit, however old".
  final Set<String> _committing = {};

  /// How many of this backend's stagings are under way: their bytes are on the disk
  /// before their id is known, so they are not in [_committing] yet. Edge case E33
  /// (docs/DESIGN.md, section 12): a staged object is made, and written, before
  /// `stage` returns its id, and `recover` took one that looked old (a stream that
  /// stalled for longer than the grace, or a clock ahead of the disk's) for a leftover
  /// and discarded it; the commit then named bytes that were gone, and the write was
  /// acknowledged with the previous bytes, or none, at the key. Found by a scenario
  /// seed; guarded by "a staging under way is not taken for a leftover, however old it
  /// looks".
  int _staging = 0;

  /// Notes whose files are in sync, to be cleared together.
  final List<int> _settled = [];
  Timer? _clearTimer;

  /// Runs [body] after every file operation asked for before it.
  Future<T> _inOrder<T>(Future<T> Function() body) {
    final result = _queue.then((_) => body());
    _queue = result.then<void>((_) {}, onError: (Object _) {});
    return result;
  }

  /// Key settles waiting for their turn in the queue, and the callers waiting on each.
  final List<(String, Completer<_Settled>)> _pendingSettles = [];

  /// Whether a queue entry that runs [_pendingSettles] is waiting.
  bool _settleQueued = false;

  /// How many keys one entry settles at once.
  static const int _settlesAtOnce = 16;

  /// Settles [key] in the queue's order, with the other keys that ask before its turn
  /// comes: the queue runs them as one entry, [_settlesAtOnce] at a time, instead of one
  /// entry each.
  ///
  /// Edge case E40 (docs/DESIGN.md, section 12): settled one at a time, a write that
  /// arrived while a burst was settling waited for the whole of it. Measured on a Mac
  /// (SQLite, files, `tool/bench_burst_latency.dart`, three alternating runs): a write
  /// begun 20 ms into a burst of 50 took 94 to 102 ms, against 6.4 ms alone, and the last
  /// of 50 writes begun together was acknowledged at 126 to 138 ms. Grouped: 29 to
  /// 31 ms, and 51 to 53; a write alone is the same (6.2 to 6.8 ms). Not a bug but a
  /// cost; found by the owner's question whether a burst delays the files the
  /// application waits for. Guarded by "a burst's settles run together, at most sixteen
  /// at once".
  ///
  /// Why it is safe: a settle makes a key's file what its record is *now* (edge case
  /// E9), so one that runs a little earlier than its place in the queue, together with
  /// others, is no different. Distinct keys do not touch one another's files, a key asked
  /// for twice is settled once, and everything else in the queue (a prefix, a check for a
  /// lost or damaged file) is still an entry of its own that waits for the group to end.
  Future<_Settled> _settleInOrder(String key) {
    final done = Completer<_Settled>();
    _pendingSettles.add((key, done));
    if (!_settleQueued) {
      _settleQueued = true;
      unawaited(_inOrder(_settlePending));
    }
    return done.future;
  }

  /// The queue entry of [_settleInOrder]: settles every key waiting, distinct keys
  /// together and a key asked for twice once, each caller told its own outcome (one
  /// key that fails fails its callers only, and its note stays owed: edge case E5).
  Future<void> _settlePending() async {
    // A key that asks from here on is settled by the next entry, so the queue's order
    // among the entries that are not settles is as it was.
    _settleQueued = false;
    final callers = <String, List<Completer<_Settled>>>{};
    for (final (key, done) in _pendingSettles) {
      callers.putIfAbsent(key, () => []).add(done);
    }
    _pendingSettles.clear();
    final keys = callers.keys.toList();
    var next = 0;
    // A few workers that each take the next key: a slow settle holds up one worker, not
    // a whole row of them.
    Future<void> worker() async {
      while (next < keys.length) {
        final key = keys[next++];
        try {
          final settled = await _settle(key);
          for (final done in callers[key]!) {
            done.complete(settled);
          }
        } catch (error, stackTrace) {
          for (final done in callers[key]!) {
            done.completeError(error, stackTrace);
          }
        }
      }
    }

    await Future.wait([
      for (
        var i = 0;
        i < (keys.length < _settlesAtOnce ? keys.length : _settlesAtOnce);
        i++
      )
        worker(),
    ]);
  }

  /// Makes the file at [key] what its record says, as the record is now: the staged
  /// bytes it names are renamed over the key, or, with no record, the file is deleted.
  /// Returns the staged object the record names, if any, and whether this call put it
  /// at the key.
  ///
  /// Edge case E9 (docs/DESIGN.md, section 12): a note names a place, not an action.
  /// Replayed as actions ("put these bytes", "delete that file") in order, the notes of
  /// a key written, deleted and written again undid the last write. Found while
  /// designing the journal; guarded by "notes left for a key that was deleted and
  /// written again do not undo the last write".
  Future<_Settled> _settle(String key) async {
    final entry = await _metadata.entry(partition, key);
    if (entry == null) {
      await _data.delete(key);
      return const _Settled(null, moved: false);
    }
    final staged = entry.staged;
    if (staged == null) return const _Settled(null, moved: false);
    // False when it is not staged: promoted already (the key holds it), or gone. (A
    // statement of its own, not `staged != null && await …`: edge case E10, see
    // `adopt`.)
    final moved = await _data.promote(staged, key);
    return _Settled(staged, moved: moved);
  }

  /// Makes the files under [prefix] what the records say: files with no record are
  /// deleted, and staged bytes a record names are promoted.
  Future<void> _settlePrefix(String prefix) async {
    final records = await _metadata.stagedUnder(partition, prefix);
    if (records.isEmpty) {
      // Nothing is left under the prefix: the whole subtree goes at once. A write that
      // commits after this read waits its turn behind this operation, and its bytes
      // are staged, which a delete of objects does not touch.
      await _data.deletePrefix(prefix);
      return;
    }
    // The files are listed first and the records read after: a file that is listed has
    // had its record since before the listing, unless the record was removed.
    // Edge case E8 (docs/DESIGN.md, section 12): read the other way round, a write that
    // landed under the prefix in between lost its file. Guarded by "a prefix delete and
    // a write under it, in either order, end in sync".
    final files = await _data.list(prefix);
    final current = await _metadata.stagedUnder(partition, prefix);
    for (final file in files) {
      if (!current.containsKey(file.key)) await _data.delete(file.key);
    }
    for (final record in current.entries) {
      final staged = record.value;
      if (staged != null) await _data.promote(staged, record.key);
    }
  }

  /// Does the file operation the note [note] is for, in its turn, and marks the note
  /// to be cleared. While it waits or runs, a read of the key waits for it. Returns the
  /// staged object the key's record names afterwards, if any, and whether this call
  /// put it at the key.
  Future<_Settled> _afterCommit({
    String? key,
    String? prefix,
    int? note,
  }) async {
    if (key != null) {
      _busyKeys[key] = (_busyKeys[key] ?? 0) + 1;
    } else {
      _busyPrefixes.add(prefix!);
    }
    try {
      final _Settled settled;
      if (key != null) {
        settled = await _settleInOrder(key);
        // Whatever failed for this key before is done now too.
        _unsettled.remove(key)?.forEach(_clearLater);
      } else {
        settled = const _Settled(null, moved: false);
        await _inOrder(() => _settlePrefix(prefix!));
      }
      if (note != null) _clearLater(note);
      return settled;
    } catch (_) {
      // The note stays owed. A read of the key tries again, and so does the next open.
      if (key != null && note != null) {
        _unsettled.putIfAbsent(key, () => []).add(note);
      }
      rethrow;
    } finally {
      if (key != null) {
        final left = _busyKeys[key]! - 1;
        if (left == 0) {
          _busyKeys.remove(key);
        } else {
          _busyKeys[key] = left;
        }
      } else {
        _busyPrefixes.remove(prefix);
      }
    }
  }

  /// Waits until no file operation is waiting or running for [key], and does again
  /// one that failed.
  ///
  /// Edge case E4 (docs/DESIGN.md, section 12): between a commit and its rename the key
  /// still holds the previous bytes, and a read that did not wait would return them
  /// under the new record. Guarded by "a read of a key waits for the file operation
  /// owed for it, and sees the new bytes" (a test written when a mutation showed none
  /// overlapped a read with its write).
  Future<void> _ready(String key) async {
    while (_busyKeys.containsKey(key) || _busyPrefixes.any(key.startsWith)) {
      await _queue;
    }
    if (_unsettled.containsKey(key)) await _afterCommit(key: key);
  }

  /// Clears [note] with the others that settle in the next moments: one small
  /// transaction for many, not one each.
  void _clearLater(int note) {
    _settled.add(note);
    _clearTimer ??= Timer(const Duration(seconds: 1), () {
      _clearTimer = null;
      unawaited(_clearSettled());
    });
  }

  Future<void> _clearSettled() async {
    if (_settled.isEmpty) return;
    final notes = List.of(_settled);
    _settled.clear();
    try {
      await _metadata.clearOperations(notes);
    } catch (error, stackTrace) {
      // They stay, and are done again at the next open, which changes nothing.
      _onError?.call(error, stackTrace);
    }
  }

  /// Finishes what was left unfinished: every file operation the journal owes that is
  /// older than [olderThan], then every staged object older than that which no record
  /// is waiting for. [open] runs it; it is safe to run at any time.
  Future<void> recover({Duration olderThan = Duration.zero}) async {
    checkNotDisposed();
    final before = _now().subtract(olderThan);
    final owed = await _metadata.owedOperations(
      partition,
      before: olderThan == Duration.zero ? null : before,
    );
    for (final operation in owed) {
      await _afterCommit(
        key: operation.key,
        prefix: operation.prefix,
        note: operation.id,
      );
    }
    await _clearSettled();
    // What is still staged now has no note. Nearly always it was never committed (a
    // kill in the middle of a write), or was replaced before it was promoted, and
    // nothing names it. But a record may name it all the same: a rename is not on the
    // disk the moment it returns, and a power cut can undo one whose note was already
    // cleared. So the records are asked before anything is thrown away.
    //
    // Edge case E1 (docs/DESIGN.md, section 12). Found while writing the design down;
    // guarded by "a power cut that undid a rename after its note was cleared: the
    // staged bytes are put in place, not thrown away".
    final listed = await _data.listStaged();
    // Read with the listing, before anything else can run: a staging under way now may
    // be in the listing under an id this backend does not know yet (edge case E33, at
    // [_staging]). While one is, nothing unnamed is thrown away; the next look does it.
    final staging = _staging > 0;
    final left = [
      for (final staged in listed)
        if (!_committing.contains(staged.id) &&
            (olderThan == Duration.zero || !staged.modified.isAfter(before)))
          staged.id,
    ];
    if (left.isEmpty) return;
    final named = await _metadata.keysNamingStaged(partition, left.toSet());
    for (final id in left) {
      try {
        final key = named[id];
        if (key != null) {
          // Named by a record, so committed: putting it in place is right whoever
          // staged it.
          await _afterCommit(key: key);
        } else if (!staging) {
          await _data.discardStaged(id);
        }
      } catch (error, stackTrace) {
        // One that a writer still holds open cannot be removed, and is not ours.
        _onError?.call(error, stackTrace);
      }
    }
  }

  // ── Write ──────────────────────────────────────────────────────────────────

  @override
  Future<void> write(
    String key,
    Uint8List bytes, [
    WriteOptions options = const WriteOptions(),
  ]) async {
    checkNotDisposed();
    validateKey(key);
    final staging = _stage(() => _data.stageBytes(bytes))
      // Awaited below, after the sum: a failure in between is not an uncaught error.
      // (It is rethrown by that await.)
      ..ignore();
    // Summed while the bytes are being written, a slice at a time ([Checksum.ofInSlices]).
    final checksum = await Checksum.ofInSlices(bytes);
    final staged = await staging;
    options.onProgress?.call(bytes.length, bytes.length);
    await _commit(
      key,
      staged,
      options.contentType,
      options.metadata,
      checksum: checksum,
    );
  }

  @override
  Future<void> writeStream(
    String key,
    Stream<List<int>> byteStream, [
    WriteOptions options = const WriteOptions(),
  ]) async {
    checkNotDisposed();
    validateKey(key);
    final onProgress = options.onProgress;
    final checksum = Checksum();
    final staged = await _stage(
      () => _data.stage(
        _summed(byteStream, checksum),
        onProgress: onProgress == null
            ? null
            : (written) => onProgress(written, null),
      ),
    );
    await _commit(
      key,
      staged,
      options.contentType,
      options.metadata,
      checksum: checksum.value,
    );
  }

  /// [bytes] as they are, each chunk added to [checksum] as it passes.
  static Stream<List<int>> _summed(
    Stream<List<int>> bytes,
    Checksum checksum,
  ) => bytes.map((chunk) {
    checksum.add(chunk);
    return chunk;
  });

  @override
  Future<void> importFile(
    String key,
    String path, {
    bool move = false,
    WriteOptions options = const WriteOptions(),
  }) async {
    checkNotDisposed();
    validateKey(key);
    // Not summed here: the bytes do not pass through (a move is a rename, a copy the
    // system's), and reading a moved-in video again to sum it would cost a whole read. A
    // caller that has read them already gives the sum ([crc32MetadataKey]), which the record
    // keeps but this backend has not verified, so the first whole read of the session does.
    // Without one the record has none, and a read of it is not checked.
    final given = _givenChecksum(options.metadata);
    final staged = await _stage(() => _data.stageFile(path, move: move));
    await _commit(
      key,
      staged,
      options.contentType,
      options.metadata,
      checksum: given,
      checked: false,
      // A file that was moved in goes back where it was if its record cannot be
      // written: it may be the only copy. Edge case E3 (docs/DESIGN.md, section 12);
      // guarded by "a file moved in is given back when its record cannot be committed".
      giveBackTo: move ? path : null,
    );
  }

  /// The CRC-32 an importer gave in [metadata] under [crc32MetadataKey], or null. Refused before
  /// anything is staged when it is not a CRC-32: a number from 0 to 4294967295.
  static int? _givenChecksum(Map<String, String> metadata) {
    final raw = metadata[crc32MetadataKey];
    if (raw == null) return null;
    final value = int.tryParse(raw);
    if (value == null || value < 0 || value > 0xffffffff) {
      throw ArgumentError.value(
        raw,
        'options.metadata[$crc32MetadataKey]',
        'is not a CRC-32: a whole number from 0 to 4294967295',
      );
    }
    return value;
  }

  /// [metadata] without [crc32MetadataKey]: it is how an import is given its sum, never
  /// something a record keeps among the caller's own metadata.
  static Map<K, V> _withoutChecksumKey<K, V>(Map<K, V> metadata) =>
      metadata.containsKey(crc32MetadataKey)
      ? {
          for (final entry in metadata.entries)
            if (entry.key != crc32MetadataKey) entry.key: entry.value,
        }
      : metadata;

  /// Stages bytes, and marks them as this backend's own until they are committed: from
  /// before they are on the disk ([_staging]), and by their id once it is known.
  Future<StagedObject> _stage(Future<StagedObject> Function() stage) async {
    _staging++;
    try {
      final staged = await stage();
      _committing.add(staged.id);
      return staged;
    } finally {
      _staging--;
    }
  }

  /// Commits the record of [staged] as the object at [key], then puts the bytes there.
  Future<void> _commit(
    String key,
    StagedObject staged,
    String? contentType,
    Map<String, String> callerMetadata, {
    String? giveBackTo,
    int? checksum,
    bool? checked,
  }) async {
    try {
      final before = _listeners.isEmpty ? 0 : await _total();
      final int note;
      try {
        note = await _metadata.commitStaged(
          partition,
          ObjectInfo(
            key: key,
            size: staged.size,
            lastModified: staged.modified,
            contentType: contentType,
            metadata: _withoutChecksumKey(callerMetadata),
          ),
          staged: staged.id,
          checksum: checksum,
        );
      } catch (_) {
        // No record names the bytes: they are not an object, and never were.
        if (giveBackTo != null) {
          await _data.returnStaged(staged.id, giveBackTo);
        } else {
          await _data.discardStaged(staged.id);
        }
        rethrow;
      }
      // Bytes this backend wrote count as checked (with a checksum to check against); an
      // import's do not, even with one given: nobody here has summed them.
      _know(key, checksum, checked: checked ?? checksum != null);
      final settled = await _afterCommit(key: key, note: note);
      if (settled.staged != staged.id) {
        // Another write, or a delete, of the key was committed before these bytes
        // were put there: the record names other bytes, and these are nobody's.
        // Edge case E2 (docs/DESIGN.md, section 12); guarded by "writes, overwrites,
        // deletes and copies of a few keys, all at once".
        await _data.discardStaged(staged.id);
      } else if (!settled.moved) {
        await _failIfLost(key, staged, checksum);
      }
      if (_listeners.isNotEmpty) await _tellGrowth(before);
    } finally {
      _committing.remove(staged.id);
    }
  }

  /// The record of [key] names [staged], and this write's promotion found it no longer
  /// staged. Nearly always another promotion put it there first (a read, or another
  /// tab, settling the key). If the key does not hold it, its bytes were removed before
  /// they were put in place: the record says what is not there, so it goes, with the
  /// file at the key, and the write fails instead of being acknowledged.
  ///
  /// Edge case E35 (docs/DESIGN.md, section 12). Only another process can remove them:
  /// this backend never takes its own staging for a leftover (E33), but another tab,
  /// or a second instance of a desktop application, knows a staging under way only by
  /// its age, and takes one older than its grace for a leftover. Before this check the
  /// write was acknowledged with the previous bytes, or none, at the key. The key is
  /// compared by size, the one thing a rename cannot change: bytes of the same size at
  /// the key are summed when this write's were ([checksum]), so they are told from these
  /// exactly; with no checksum (an import), bytes of the same size are taken for these,
  /// and a loss is missed when the previous object had the same size. Found by a
  /// scenario seed; guarded by "a write whose staged bytes another process removed
  /// fails, and leaves nothing at the key" and "... even when the previous object had
  /// the same size".
  Future<void> _failIfLost(
    String key,
    StagedObject staged,
    int? checksum,
  ) async {
    final landed = await _data.stat(key);
    if (landed != null && landed.size == staged.size) {
      // A rare path (another settle got there first), so the bytes may be read whole.
      if (checksum == null || await _sumOfFile(key) == checksum) return;
    }
    final lost = await _inOrder(() async {
      final entry = await _metadata.entry(partition, key);
      // Another write, or a delete, of the key since: the key is that one's now.
      if (entry == null || entry.staged != staged.id) return false;
      final removed = await _metadata.removeIfUnchanged(partition, key, entry);
      if (!removed) return false;
      // In the same turn, so no settle of the key comes between. A crash before the
      // delete leaves the previous bytes at the key with no record, which a repair
      // adopts: under a content key, the same bytes.
      await _data.delete(key);
      return true;
    });
    if (lost) {
      throw WriteError(key, cause: StagedBytesLost(staged.id));
    }
  }

  // ── Read ───────────────────────────────────────────────────────────────────

  @override
  Stream<List<int>> readStream(String key) async* {
    checkNotDisposed();
    await _ready(key);
    final checksum = _isChecked(key) ? null : Checksum();
    try {
      // Not `yield*`: that hands the stream's error to the listener without this
      // function ever seeing it, so a lost file's record was never dropped. Edge case
      // E6 (docs/DESIGN.md, section 12); guarded by "a stream read that finds no file
      // does the same".
      await for (final chunk in _data.readStream(key)) {
        checksum?.add(chunk);
        yield chunk;
      }
    } on FileNotFoundError {
      await _dropIfLost(key);
      rethrow;
    }
    _noteUse(key);
    // Read whole: checked, and a damaged object fails the stream at its end, after the
    // bytes (a stream cannot take them back).
    if (checksum != null) await _check(key, checksum.value);
  }

  /// A whole read, checked against the record's checksum ([_check]).
  @override
  Future<Uint8List> read(String key) async {
    final bytes = await _reading(key, () => _data.read(key));
    if (!_isChecked(key)) await _check(key, await Checksum.ofInSlices(bytes));
    return bytes;
  }

  @override
  Future<Uint8List> readRange(
    String key, {
    required int start,
    required int length,
  }) => _reading(key, () => _data.readRange(key, start: start, length: length));

  @override
  Future<MaterializedFile> materialize(
    String key, {
    bool decrypt = true,
    bool exclusive = false,
  }) => _reading(key, () => _data.materialize(key, exclusive: exclusive));

  /// Reads [key] with [read] once its file is in sync, notes the use, and, when the
  /// file is not there, drops a record that says it is.
  Future<T> _reading<T>(String key, Future<T> Function() read) async {
    checkNotDisposed();
    await _ready(key);
    final T result;
    try {
      result = await read();
    } on FileNotFoundError {
      await _dropIfLost(key);
      rethrow;
    }
    _noteUse(key);
    return result;
  }

  /// A read found no file at [key]. If a record still says there is one, and nothing is
  /// owed for the key, the file was removed from outside: the record is dropped, so the
  /// cache stops offering what it does not have.
  Future<void> _dropIfLost(String key) async {
    try {
      final lost = await _inOrder(() async {
        final entry = await _metadata.entry(partition, key);
        if (entry == null) return false;
        final staged = entry.staged;
        if (staged != null) {
          // Its bytes may still be staged (a rename a power cut undid, edge case E1,
          // or one another tab has not done yet): put them where they belong instead
          // of dropping the record. (A statement of its own, not
          // `staged != null && await …`: edge case E10, see `adopt`.)
          final waiting = await _data.isStaged(staged);
          if (waiting) {
            await _data.promote(staged, key);
            return false;
          }
        }
        // Looked at after the staged bytes, in the order a rename moves them. Edge case
        // E34 (docs/DESIGN.md, section 12): looked at first, the key was empty, another
        // tab's rename then moved the bytes, the staged place was empty too, and the
        // record of a write that had landed was dropped. Found by a scenario seed with
        // two tabs; guarded by "a look for a lost file that races another tab's rename
        // keeps the record".
        if (await _data.exists(key)) return false;
        // Removed only if it is still the record judged lost. Edge case E32
        // (docs/DESIGN.md, section 12): the look for lost files runs beside the
        // callers, and a write of the key commits its record outside this queue (only
        // its rename waits here). Removed by key, that new record went, the write's
        // rename then found no record and deleted its bytes: an acknowledged write
        // lost. Found by a scenario seed under load; guarded by "a look for lost files
        // does not drop the record of a write committed meanwhile".
        return _metadata.removeIfUnchanged(partition, key, entry);
      });
      if (lost) _onLost?.call(key);
    } catch (error, stackTrace) {
      _onError?.call(error, stackTrace);
    }
  }

  /// Checks a whole read of [key], whose bytes sum to [checksum], against the record's
  /// checksum: what this backend knows of it ([_sums]), or else the record. A read
  /// that agrees, or of a record with no checksum, passes. One that disagrees is
  /// looked at again before anything is decided ([_dropIfDamaged]); damaged bytes
  /// throw [CorruptedFileError], and their object goes.
  ///
  /// What it finds that nothing else does: a file torn by a power cut, or changed from
  /// outside to other bytes, even of the same size (a repair compares sizes only).
  Future<void> _check(String key, int checksum) async {
    final int? expected;
    final known = _sums[key];
    if (known != null) {
      expected = known.checksum;
    } else {
      final entry = await _metadata.entry(partition, key);
      if (entry == null) return;
      expected = entry.checksum;
      _know(key, expected);
    }
    if (expected == null) return;
    if (expected == checksum) {
      _know(key, expected, checked: true);
      return;
    }
    if (await _dropIfDamaged(key, checksum)) throw CorruptedFileError(key);
  }

  /// A whole read of [key] summed to [checksum], which is not what this backend knew.
  /// Decides, in turn with this backend's file operations, whether the bytes are
  /// damaged; if they are, deletes the file and then the record (a crash between
  /// leaves a record with no file, which the next read drops, never damaged bytes a
  /// repair would take for an object), tells `onLost`, and returns true.
  ///
  /// Edge case E36 (docs/DESIGN.md, section 12): a disagreement is not enough. What
  /// this backend knew may be stale (another tab wrote the key since), and another
  /// tab's write may have committed its record and not yet renamed its bytes, so the
  /// previous bytes are at the key under the new record. Judged on the hint alone, a
  /// good object, or another tab's write in flight, was deleted. So the record is read
  /// again, a rename on its way leaves it alone, and the file is summed again as it is
  /// now. Found writing the checksum against the cases of E34; guarded by "a read that
  /// disagrees with a checksum another tab has replaced is not taken for damage" and
  /// "a read while another tab's rename is on its way is not taken for damage".
  Future<bool> _dropIfDamaged(String key, int checksum) async {
    try {
      final damaged = await _inOrder(() async {
        final entry = await _metadata.entry(partition, key);
        if (entry == null) {
          _sums.remove(key);
          return false;
        }
        final expected = entry.checksum;
        _know(key, expected, checked: expected == checksum);
        if (expected == null || expected == checksum) return false;
        final staged = entry.staged;
        if (staged != null) {
          // (A statement of its own, not `staged != null && await …`: edge case E10.)
          final waiting = await _data.isStaged(staged);
          if (waiting) return false;
        }
        final now = await _sumOfFile(key);
        // Gone (a read's look for a lost file deals with that), or a rename landed
        // since the read: the bytes at the key are the record's.
        if (now == null || now == expected) return false;
        await _data.delete(key);
        await _metadata.removeIfUnchanged(partition, key, entry);
        _sums.remove(key);
        return true;
      });
      if (damaged) _onLost?.call(key);
      return damaged;
    } catch (error, stackTrace) {
      _onError?.call(error, stackTrace);
      return false;
    }
  }

  /// The checksum of the file at [key] as it is now, read as a stream (it may be large),
  /// or null when there is no file.
  Future<int?> _sumOfFile(String key) async {
    final checksum = Checksum();
    try {
      await for (final chunk in _data.readStream(key)) {
        checksum.add(chunk);
      }
    } on FileNotFoundError {
      return null;
    }
    return checksum.value;
  }

  /// Notes a use of [key], without waiting for it: a read does not wait for, or fail
  /// on, the record of itself.
  void _noteUse(String key) {
    unawaited(_metadata.noteUse(partition, key, _now()));
  }

  // ── Metadata ───────────────────────────────────────────────────────────────

  @override
  Future<ObjectInfo?> head(String key) async {
    checkNotDisposed();
    final entry = await _metadata.entry(partition, key);
    if (entry != null) {
      _know(key, entry.checksum);
      return entry.info;
    }
    if (!_recoveryPending) return null;
    // No record, and the repair has not finished: the record may be one that was
    // lost with the database. If the file is there, its record is made now, and the
    // caller is not told that an object it has is missing. Edge case E18 (docs/DESIGN.md,
    // section 12); guarded by "an object looked up before the repair reaches it is
    // found, and its record made there and then".
    final file = await _data.stat(key);
    if (file == null) return null;
    await _metadata.adopt(partition, file);
    final adopted = await _metadata.entry(partition, key);
    if (adopted != null) _know(key, adopted.checksum);
    return adopted?.info;
  }

  @override
  Future<bool> exists(String key) async => await head(key) != null;

  @override
  Future<List<ObjectInfo>> list(String prefix) {
    checkNotDisposed();
    return _metadata.list(partition, prefix);
  }

  /// The objects whose metadata says that the MD5 of their bytes is [md5] (base64 of the raw
  /// digest, written under `md5MetadataKey`), by key. Answered from an index of the records:
  /// no record is scanned and no file is read, so it costs the same however many objects the
  /// partition holds. The digest is the writer's: it is neither computed nor checked here,
  /// and an object written without it is not found.
  Future<List<ObjectInfo>> withMd5(String md5) {
    checkNotDisposed();
    return _metadata.withMd5(partition, md5);
  }

  @override
  Future<void> updateMetadata(
    String key, {
    String? contentType,
    Map<String, String> metadata = const {},
  }) async {
    checkNotDisposed();
    await _bringBack(key);
    return _metadata.replaceMetadata(
      partition,
      key,
      contentType: contentType,
      metadata: _withoutChecksumKey(metadata),
    );
  }

  @override
  Future<void> patchMetadata(String key, Map<String, String?> changes) async {
    checkNotDisposed();
    await _bringBack(key);
    return _metadata.patch(partition, key, _withoutChecksumKey(changes));
  }

  /// While the repair is pending, makes the record of [key] now if its file is there
  /// and its record is not back yet, for an operation that changes the record.
  ///
  /// Edge case E18 (docs/DESIGN.md, section 12): without it, a metadata change of an
  /// object the repair had not reached failed as not found. Found by the scenario
  /// tests' model; guarded by "while a lost database is repaired, a delete of an object
  /// whose record is not back yet stays deleted".
  Future<void> _bringBack(String key) async {
    if (_recoveryPending) await head(key);
  }

  // ── Delete and copy ────────────────────────────────────────────────────────

  /// Always settles the key, whether a record was removed or not: edge case E17
  /// (docs/DESIGN.md, section 12), see `JournaledMetadataStore.removeLogged`.
  @override
  Future<void> delete(String key) async {
    checkNotDisposed();
    final note = await _metadata.removeLogged(partition, key);
    _sums.remove(key);
    await _afterCommit(key: key, note: note);
  }

  @override
  Future<void> deletePrefix(String prefix) async {
    checkNotDisposed();
    final note = await _metadata.removePrefixLogged(partition, prefix);
    _sums.removeWhere((key, _) => key.startsWith(prefix));
    await _afterCommit(prefix: prefix, note: note);
  }

  @override
  Future<void> copy(String sourceKey, String destKey) async {
    checkNotDisposed();
    validateKey(destKey);
    // A lookup, which finds the source while the repair has not brought its record
    // back yet (edge case E18: a copy of such an object failed as not found).
    final info = await head(sourceKey);
    if (info == null) throw FileNotFoundError(sourceKey);
    if (sourceKey == destKey) return;
    await _ready(sourceKey);
    final checksum = Checksum();
    final staged = await _stage(
      () => _data.stage(_summed(_data.readStream(sourceKey), checksum)),
    );
    try {
      // The source was read whole: a damaged one is not copied.
      if (!_isChecked(sourceKey)) await _check(sourceKey, checksum.value);
    } catch (_) {
      _committing.remove(staged.id);
      await _data.discardStaged(staged.id);
      rethrow;
    }
    await _commit(destKey, staged, info.contentType, {
      for (final entry in info.metadata.entries)
        if (!_useKeys.contains(entry.key)) entry.key: entry.value,
    }, checksum: checksum.value);
  }

  /// Clears the notes of the operations that have finished, now and not in a moment:
  /// for when the application is about to pause or close. A note that is not cleared
  /// costs nothing but a repeat of its operation at the next open.
  Future<void> flush() async {
    checkNotDisposed();
    _clearTimer?.cancel();
    _clearTimer = null;
    await _queue;
    await _clearSettled();
  }

  /// Stops this backend: it waits for the file operations in hand and clears their
  /// notes. The stores are not closed.
  @override
  Future<void> dispose() async {
    if (isDisposed) return;
    markDisposed();
    _gone.complete();
    _listeners.clear();
    _clearTimer?.cancel();
    _clearTimer = null;
    await _checking;
    // A repair stops at its next page, and has written down where.
    await _repairing;
    await _queue;
    await _clearSettled();
  }

  // ── UsageSource ────────────────────────────────────────────────────────────

  /// Whether [prefix] is the whole partition.
  bool _wholePartition(String prefix) => prefix == keyPrefix;

  @override
  Future<int?> bytesUnder(String prefix) {
    checkNotDisposed();
    return _metadata.totalBytes(
      partition: partition,
      prefix: _wholePartition(prefix) ? '' : prefix,
    );
  }

  @override
  Future<List<ObjectInfo>?> candidates(
    String prefix, {
    required EvictionOrder order,
    int? limit,
    int skip = 0,
  }) {
    checkNotDisposed();
    return _metadata.candidates(
      partitions: {partition},
      prefix: _wholePartition(prefix) ? '' : prefix,
      order: order,
      limit: limit ?? 0x7fffffff - skip,
      skip: skip,
    );
  }

  final List<({String prefix, UsageGrowthListener listener})> _listeners = [];

  @override
  void Function() addGrowthListener(
    String prefix,
    UsageGrowthListener listener,
  ) {
    final entry = (prefix: prefix, listener: listener);
    _listeners.add(entry);
    return () => _listeners.remove(entry);
  }

  /// The bytes the whole partition holds.
  Future<int> _total() => _metadata.totalBytes(partition: partition);

  /// Calls each listener whose prefix holds more than it did before the write.
  Future<void> _tellGrowth(int partitionBefore) async {
    for (final entry in List.of(_listeners)) {
      try {
        if (_wholePartition(entry.prefix)) {
          final bytes = await _total();
          if (bytes > partitionBefore) entry.listener(bytes);
        } else {
          // Another prefix: there is no record of what it held before, so say what it
          // holds now and let the lifecycle decide.
          entry.listener(
            await _metadata.totalBytes(
              partition: partition,
              prefix: entry.prefix,
            ),
          );
        }
      } catch (error, stackTrace) {
        _onError?.call(error, stackTrace);
      }
    }
  }

  // ── Files removed or added from outside ────────────────────────────────────
  //
  // The journal keeps every change the cache makes in sync; nothing it does can leave a
  // record without its file. What it cannot see is a file removed or added from
  // outside: the OS clearing a cache folder, a cleaner, a user. Three things look:
  //
  // - every read: one that finds no file drops the record (`_dropIfLost`);
  // - the oldest records, at every open and every timed pass ([_checkOldest]): a purge
  //   of a cache folder takes everything, or the oldest first, so a handful tells at
  //   once, and the partition is repaired (all of it, in the background);
  // - the sweep ([_sweep]): the repair's own walk of every file and record, all of it, at
  //   every open, in the background (and at a timed pass a day after the last), so every
  //   file and record is compared at each start of the application, files added from
  //   outside included. One cut short by a close goes on from where it stopped (kept in
  //   the database).

  /// How many of the oldest records [open] and [reconcile] look at for a purge. At the
  /// open as well as on a timer: edge case E30 (docs/DESIGN.md, section 12), the OS
  /// clears caches while the application is closed and a short session never reaches
  /// the first timed pass. Guarded by "files the OS removed while the application was
  /// closed are noticed at the next open".
  static const int reconcileSample = 16;

  /// The sweep that [open], or a timed pass, started in the background, if it is going.
  Future<RepairReport?>? _checking;

  /// Completes when the sweep that [open], or the last timed pass, started is done.
  Future<void> get checked async {
    await _checking;
  }

  /// Called by the lifecycle before each timed pass. The journal keeps the files and
  /// the records in sync, so there is nothing to compare; this does what only time
  /// reveals. It finishes what a process that died (another tab) left owed for more
  /// than a minute, looks at the oldest records for a purge ([_checkOldest]), takes up
  /// a repair that was cut short or failed, and starts the sweep in the background when it
  /// is due ([_sweep]), without waiting for it ([checked] does).
  @override
  Future<void> reconcile(String prefix) async {
    checkNotDisposed();
    final grace = _staleAfter > const Duration(minutes: 1)
        ? _staleAfter
        : const Duration(minutes: 1);
    await recover(olderThan: grace);
    await _checkOldest();
    final state = await _metadata.repairState(partition);
    if (!state.done && !state.sweep) {
      // A repair after a loss, cut short or failed: in the background, all of it.
      _recoveryPending = true;
      _startRepair();
    } else {
      _checking = _sweep(atOpen: false);
    }
  }

  /// Looks at the [reconcileSample] oldest records for a file that is gone. If one is,
  /// its record is dropped, and, since a purge of a cache folder rarely takes one file,
  /// the partition is repaired. Never throws: what fails is told to `onError`, and the
  /// next look tries again.
  Future<void> _checkOldest() async {
    try {
      final oldest = await _metadata.candidates(
        partitions: {partition},
        order: EvictionOrder.oldestWritten,
        limit: reconcileSample,
      );
      if (await _dropLost(oldest) > 0) await _repairAfterLoss();
    } catch (error, stackTrace) {
      _onError?.call(error, stackTrace);
    }
  }

  /// Drops the record of each of [sample] whose file is gone, and returns how many.
  Future<int> _dropLost(List<ObjectInfo> sample) async {
    var lost = 0;
    for (final info in sample) {
      if (isDisposed) break;
      if (_busyKeys.containsKey(info.key)) continue;
      if (await _data.exists(info.key)) continue;
      await _dropIfLost(info.key);
      lost++;
    }
    return lost;
  }

  /// Marks the partition for a repair, before the listing is taken (see
  /// `markRepairNeeded`), and starts it in the background ([repaired]).
  Future<void> _repairAfterLoss() async {
    if (isDisposed) return;
    await _metadata.markRepairNeeded(partition);
    _recoveryPending = true;
    _startRepair();
  }

  @override
  Future<void> forget(String key) async {
    checkNotDisposed();
    _sums.remove(key);
    await _metadata.remove(partition, key);
  }
}

/// What settling a key found: the staged object its record names, if any, and whether
/// that settle put it at the key (false when it was not staged any more).
class _Settled {
  const _Settled(this.staged, {required this.moved});

  final String? staged;
  final bool moved;
}

/// What `onError` is told when the data of a partition holds the sidecars that cellar's
/// `FileSystemBackend` writes beside its objects (edge case E41, `docs/DESIGN.md` section
/// 12): the directory was written by that backend, and is being opened with this one.
///
/// This backend reads none of what a sidecar holds (the content type, the caller's
/// metadata, the use of the object), so what it makes of the directory is the files
/// alone: every object gets a record from its size and time, and **each sidecar is taken
/// for an object of its own**: it is listed and counted. Nothing is deleted, and nothing is
/// skipped. To keep the metadata, read the directory through `FileSystemBackend` and write
/// it through this backend; or start in a new directory.
class LegacySidecarsFound implements Exception {
  /// [count] sidecars were found in [partition]'s data, the first of them [example].
  const LegacySidecarsFound({
    required this.partition,
    required this.count,
    required this.example,
  });

  /// The partition whose data it is.
  final String partition;

  /// How many sidecars were found.
  final int count;

  /// The key of the first, in the order of the keys.
  final String example;

  @override
  String toString() =>
      'LegacySidecarsFound: the data of partition "$partition" holds $count '
      '.meta.json files that look written by cellar\'s FileSystemBackend, such as '
      '$example, which keeps an object\'s content type and metadata in them. This '
      'backend reads none of that: it takes each of those files for an object of its '
      'own, and the content types and metadata are lost. Nothing was deleted. Read the '
      'directory through FileSystemBackend and write it through this backend, or use a '
      'new directory.';
}

/// The cause of the [WriteError] of a write whose staged bytes were removed before they
/// were put at the key (edge case E35, `docs/DESIGN.md` section 12): by another process
/// that took them for a leftover, its grace being shorter than the write took. Nothing
/// is at the key afterwards; the write can be tried again.
class StagedBytesLost implements Exception {
  /// The bytes staged as [staged] were gone at their promotion.
  const StagedBytesLost(this.staged);

  /// The id of the staged object that was gone.
  final String staged;

  @override
  String toString() =>
      'StagedBytesLost: the staged bytes $staged were removed before they were '
      'put at the key';
}
