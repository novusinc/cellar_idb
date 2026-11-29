@TestOn('browser')
library;

import 'package:test/test.dart';

import '../../support/engines.dart';
import '../../support/engines_web.dart';
import '../../support/store_battery.dart';

/// The same contract as on the VM, on the browser's own IndexedDB.
void main() {
  forEachEngine(runStoreBattery, [nativeEngine]);
}
