@TestOn('browser')
library;

import 'package:cellar_idb/cellar_idb.dart';
import 'package:test/test.dart';

import '../../support/repair_lock_battery.dart';

/// The default lock in a browser, on the origin's Web Locks.
void main() {
  runRepairLockBattery('the default lock (Web Locks)', defaultRepairLock);
}
