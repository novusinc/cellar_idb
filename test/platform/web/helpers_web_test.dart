@TestOn('browser')
library;

import 'package:test/test.dart';

import '../../support/helpers_battery.dart';

/// The checksum and the grouping as on the VM, compiled for a browser, where integers
/// are JavaScript numbers.
void main() => runHelpersBattery();
