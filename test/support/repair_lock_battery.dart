import 'dart:async';

import 'package:cellar_idb/cellar_idb.dart';
import 'package:test/test.dart';

/// What every [RepairLock] promises: one holder of a name at a time, an asker that
/// waits while it is held, a wait that ends when the asker goes away, and the name free
/// again when the holder's body ends, however it ends.
void runRepairLockBattery(String label, RepairLock Function() create) {
  group(label, () {
    /// A wait that never ends.
    final staying = Completer<void>().future;

    test('a second asker waits until the first lets go, then runs', () async {
      final lock = create();
      final inside = Completer<void>();
      final release = Completer<void>();
      final first = lock.run('p', until: staying, () async {
        inside.complete();
        await release.future;
        return 1;
      });
      await inside.future;
      var secondRan = false;
      final second = create().run('p', until: staying, () async {
        secondRan = true;
        return 2;
      });
      // Another name is another lock.
      expect(await lock.run('q', until: staying, () async => 4), 4);
      await Future<void>.delayed(const Duration(milliseconds: 50));
      expect(secondRan, isFalse, reason: 'it waits');
      release.complete();
      expect(await first, 1);
      expect(await second, 2);
    });

    test(
      'an asker that goes away while it waits gives up, and runs nothing',
      () async {
        final lock = create();
        final inside = Completer<void>();
        final release = Completer<void>();
        final first = lock.run('p', until: staying, () async {
          inside.complete();
          await release.future;
          return 1;
        });
        await inside.future;
        final going = Completer<void>();
        var ran = false;
        final waiting = create().run('p', until: going.future, () async {
          ran = true;
          return 2;
        });
        going.complete();
        expect(await waiting, isNull);
        release.complete();
        await first;
        expect(ran, isFalse);
      },
    );

    test('is free again when the body throws', () async {
      final lock = create();
      await expectLater(
        lock.run<int>('p', until: staying, () async => throw StateError('no')),
        throwsStateError,
      );
      expect(await lock.run('p', until: staying, () async => 1), 1);
    });
  });
}
