import 'dart:io';

import 'package:cellar/cellar_lowlevel.dart';

import 'support/crash_windows_battery.dart';
import 'support/engines.dart';
import 'support/engines_io.dart';
import 'support/temp_files_io.dart';

/// Every place a process can die between a file and its record, over files in a temp
/// folder, on the memory and SQLite engines. The same battery runs in Chrome over OPFS
/// and IndexedDB (`test/platform/web/crash_windows_web_test.dart`).
void main() {
  forEachEngine(
    (engine) => runCrashWindowsBattery(
      engine,
      newSpace: () async {
        final dir = await Directory.systemTemp.createTemp('cellar_idb_crash_');
        return (
          () => FsShimDataStore(dir.path) as DataStore,
          () => dir.delete(recursive: true),
        );
      },
      outside: TempFiles(),
    ),
    [memoryEngine, sqliteEngine],
  );
}
