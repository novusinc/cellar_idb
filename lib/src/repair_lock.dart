import 'dart:async';

import 'package:cellar_idb/src/repair_lock_web.dart'
    if (dart.library.io) 'package:cellar_idb/src/repair_lock_io.dart';

/// Keeps a partition's repair to one runner at a time, across everything that shares
/// its database: the tabs of a browser, the processes of a desktop application.
///
/// **What it guarantees, and what depends on it.** It is load-bearing for one thing:
/// **the work is not done twice**. While one runner walks a partition, another that
/// asks waits, and when it gets the lock finds the work done (or takes up what is
/// left), so a partition is listed and compared once, and the counts of what the repair
/// did are those of one walk. Waiting, not giving up, is what makes sure a repair that
/// was asked for is run: a runner that gave up the moment another held the lock could
/// miss a repair asked for just as the other let go. **No record and no file depends on
/// it.** Each page of a repair is its own transaction that checks the repair is still
/// its own (the same generation, not finished), and leaves alone what the cache changed
/// meanwhile, so two runners at once, should a lock ever fail, would each be right and
/// the second would stop at its first page after the first finished (edge case E15,
/// `docs/DESIGN.md` section 12).
///
/// **It cannot be left held.** Each implementation is one the platform releases when
/// its holder goes away, with no timer:
///
/// - [InProcessRepairLock]: held in memory, for one process that owns the database (a
///   phone, a desktop application that runs once); it goes with the process.
/// - `FileRepairLock` (native): a lock on a file, released by the operating system
///   when the process ends, however it ends; for a desktop application that may run
///   twice over one folder.
/// - `WebLocksRepairLock` (browser): the Web Locks API, shared by every tab and worker
///   of the origin, released when the request's callback ends and when the tab that
///   holds it is closed or discarded.
///
/// In every case it is also released when the repair's body ends, normally or by an
/// error, and the body ends when its backend is disposed (it stops at its next page).
/// The one way a lock is held long is a holder that is alive and not running: a browser
/// tab the browser has frozen keeps its lock until it is thawed or discarded. Another
/// tab then does not repair the partition meanwhile, and its lookups find objects whose
/// records are not back yet by looking for their files, as they do during any repair.
abstract interface class RepairLock {
  /// Runs [body] holding the lock named [name], waiting while another holds it, and
  /// returns what [body] returns; returns null, without running [body], when [until]
  /// completes first (the asker is going away).
  Future<T?> run<T extends Object>(
    String name,
    Future<T> Function() body, {
    required Future<void> until,
  });
}

/// A [RepairLock] in memory, for one process (one isolate) that owns the database.
class InProcessRepairLock implements RepairLock {
  /// A lock whose names are those of this isolate's other [InProcessRepairLock]s.
  const InProcessRepairLock();

  /// Each name that is held, and what completes when its holder lets go.
  static final Map<String, Completer<void>> _held = {};

  @override
  Future<T?> run<T extends Object>(
    String name,
    Future<T> Function() body, {
    required Future<void> until,
  }) async {
    var gone = false;
    unawaited(until.then((_) => gone = true));
    while (true) {
      if (gone) return null;
      final holder = _held[name];
      if (holder == null) break;
      await Future.any([holder.future, until]);
    }
    final mine = Completer<void>();
    _held[name] = mine;
    try {
      return await body();
    } finally {
      _held.remove(name);
      mine.complete();
    }
  }
}

/// The lock a backend uses when it is given none: Web Locks in a browser, and
/// [InProcessRepairLock] elsewhere (one process owns the database; pass a
/// `FileRepairLock` for a desktop application that may run twice).
RepairLock defaultRepairLock() => platformRepairLock();
