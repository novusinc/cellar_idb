@TestOn('browser')
library;

import 'dart:math';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:test/test.dart';

import '../../support/crash_windows_battery.dart';
import '../../support/engines.dart';
import '../../support/engines_web.dart';

/// Every place a process can die between a file and its record, as on the VM, over
/// OPFS and the browser's IndexedDB. A browser has no paths, so the test of a file moved
/// in is skipped.
void main() {
  final random = Random();
  forEachEngine(
    (engine) => runCrashWindowsBattery(
      engine,
      newSpace: () async {
        final name = 'cidb_crash_${random.nextInt(1 << 30)}';
        return (
          () => FsShimDataStore(name) as DataStore,
          () async {
            final data = FsShimDataStore(name);
            await data.deletePrefix('');
            await data.dispose();
          },
        );
      },
    ),
    [nativeEngine],
  );
}
