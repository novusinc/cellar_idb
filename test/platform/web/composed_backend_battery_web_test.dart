@TestOn('browser')
library;

import 'dart:math';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:test/test.dart';

import '../../support/backend_battery.dart';
import '../../support/engines.dart';
import '../../support/engines_web.dart';

/// The backend's contract as on the VM, over bytes in the browser's OPFS and records in
/// its IndexedDB: the pair the web store is made of. A browser has no paths, so the
/// tests of imports are skipped.
void main() {
  final random = Random();
  forEachEngine(
    (engine) => runBackendBattery(
      engine,
      newData: () async {
        final data = FsShimDataStore('cidb_battery_${random.nextInt(1 << 30)}');
        return (
          data as DataStore,
          () async {
            await data.deletePrefix('');
            await data.dispose();
          },
        );
      },
    ),
    [nativeEngine],
  );
}
