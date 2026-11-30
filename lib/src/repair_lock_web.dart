import 'dart:async';
import 'dart:js_interop';

import 'package:cellar_idb/src/repair_lock.dart';
import 'package:web/web.dart' as web;

/// The default in a browser: Web Locks, shared by every tab of the origin.
RepairLock platformRepairLock() => const WebLocksRepairLock();

/// A [RepairLock] on the Web Locks API (`navigator.locks`): one holder at a time
/// across every tab and worker of the origin. The browser releases it when the
/// callback's promise settles, and when the tab that holds it is closed or discarded.
class WebLocksRepairLock implements RepairLock {
  /// A lock on the origin's Web Locks.
  const WebLocksRepairLock();

  @override
  Future<T?> run<T extends Object>(
    String name,
    Future<T> Function() body, {
    required Future<void> until,
  }) async {
    T? result;
    Object? failure;
    StackTrace? failureTrace;
    JSPromise<JSAny?> granted(web.Lock? lock) => () async {
      // Caught here and thrown again below, as itself: through the browser's promise it
      // would come back as a JavaScript error, not the Dart one.
      try {
        result = await body();
      } catch (error, stackTrace) {
        failure = error;
        failureTrace = stackTrace;
      }
      return null;
    }().toJS;

    // The request waits while another holds the lock; when [until] completes first, it
    // is aborted and given up.
    final controller = web.AbortController();
    var aborted = false;
    unawaited(
      until.then((_) {
        aborted = true;
        controller.abort();
      }),
    );
    try {
      // The browser releases the lock when the callback's promise settles.
      await web.window.navigator.locks
          .request(
            name,
            web.LockOptions(signal: controller.signal),
            granted.toJS,
          )
          .toDart;
    } catch (_) {
      // Aborted before the lock was granted: the body never ran.
      if (aborted && result == null && failure == null) return null;
      rethrow;
    }
    final error = failure;
    if (error != null) Error.throwWithStackTrace(error, failureTrace!);
    return result;
  }
}
