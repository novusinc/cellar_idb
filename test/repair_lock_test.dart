@TestOn('vm')
library;

import 'dart:io';

import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:test/test.dart';

import 'support/repair_lock_battery.dart';

void main() {
  runRepairLockBattery(
    'InProcessRepairLock',
    () => const InProcessRepairLock(),
  );
  final dir = Directory.systemTemp.createTempSync('cellar_idb_lock_');
  tearDownAll(() => dir.deleteSync(recursive: true));
  runRepairLockBattery('FileRepairLock', () => FileRepairLock(dir.path));
}
