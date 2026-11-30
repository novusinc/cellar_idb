import 'dart:async';
import 'dart:io';

import 'package:cellar_idb/src/repair_lock.dart';

/// The default outside a browser: one process owns the database.
RepairLock platformRepairLock() => const InProcessRepairLock();

/// A [RepairLock] on a file in [directory], one file a name: held by one process at a
/// time, and released by the operating system when the process ends, however it ends
/// (a crash, a kill). For a desktop application that may run twice over one folder.
///
/// Within the process it is also an [InProcessRepairLock]: a lock on a file is the
/// process's, so the system would not refuse a second holder in the same process.
/// While another process holds it, it asks again a few times a second (the system's
/// own wait cannot be given up when [run]'s `until` completes).
class FileRepairLock implements RepairLock {
  /// A lock whose files are in [directory].
  const FileRepairLock(this.directory);

  /// Where the lock files are.
  final String directory;

  static const InProcessRepairLock _inProcess = InProcessRepairLock();

  @override
  Future<T?> run<T extends Object>(
    String name,
    Future<T> Function() body, {
    required Future<void> until,
  }) async {
    var gone = false;
    unawaited(until.then((_) => gone = true));
    final ran = await _inProcess.run(name, () async {
      final safe = name.replaceAll(RegExp('[^a-zA-Z0-9._-]'), '_');
      final file = await File(
        '$directory/.cellar_idb_lock_$safe',
      ).open(mode: FileMode.append);
      try {
        var wait = const Duration(milliseconds: 50);
        while (true) {
          if (gone) return const _NotRun();
          try {
            await file.lock(FileLock.exclusive);
            break;
          } on FileSystemException {
            // Another process holds it.
            await Future.any([Future<void>.delayed(wait), until]);
            if (wait < const Duration(seconds: 1)) wait *= 2;
          }
        }
        return _Ran(await body());
      } finally {
        // Closing the file gives the lock up too.
        await file.close();
      }
    }, until: until);
    return ran is _Ran<T> ? ran.value : null;
  }
}

/// What a holder of the file did: ran the body, or not.
sealed class _Outcome {
  const _Outcome();
}

class _Ran<T> extends _Outcome {
  const _Ran(this.value);
  final T value;
}

class _NotRun extends _Outcome {
  const _NotRun();
}
