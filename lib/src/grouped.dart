import 'dart:async';

/// Runs items in groups: one that arrives while a group is being run waits, and goes
/// in the next group with every other that arrived meanwhile. One that arrives with
/// nothing running is run at once, alone, so it waits for nothing. Each caller gets its
/// own item's result, in the order the items arrived.
class Grouped<I, R> {
  /// Groups run by [_run].
  Grouped(this._run, {required this.eachAloneOnFailure});

  /// Runs a group, and returns each item's result, in order.
  final Future<List<R>> Function(List<I> group) _run;

  /// Whether the items of a group that failed are run again one by one, so that only
  /// the one that fails alone fails. Otherwise each gets the group's error.
  final bool eachAloneOnFailure;

  final List<(I, Completer<R>)> _waiting = [];
  bool _running = false;

  /// Runs [item] in the next group, and returns its result.
  Future<R> add(I item) {
    final done = Completer<R>();
    _waiting.add((item, done));
    if (!_running) unawaited(_drain());
    return done.future;
  }

  Future<void> _drain() async {
    _running = true;
    try {
      while (_waiting.isNotEmpty) {
        final group = List.of(_waiting);
        _waiting.clear();
        try {
          final results = await _run([for (final (item, _) in group) item]);
          for (var i = 0; i < group.length; i++) {
            group[i].$2.complete(results[i]);
          }
        } catch (error, stackTrace) {
          if (!eachAloneOnFailure || group.length == 1) {
            for (final (_, done) in group) {
              done.completeError(error, stackTrace);
            }
            continue;
          }
          for (final (item, done) in group) {
            try {
              done.complete((await _run([item])).single);
            } catch (error, stackTrace) {
              done.completeError(error, stackTrace);
            }
          }
        }
      }
    } finally {
      _running = false;
    }
  }
}
