import 'dart:io';

import 'package:cellar/cellar_lowlevel.dart';

import 'support/backend_battery.dart';
import 'support/engines.dart';
import 'support/engines_io.dart';
import 'support/temp_files_io.dart';

/// The backend's contract over files in a temp folder, on the memory and SQLite
/// engines. The same battery runs in Chrome over OPFS and IndexedDB
/// (`test/platform/web/composed_backend_battery_web_test.dart`).
void main() {
  forEachEngine(
    (engine) => runBackendBattery(
      engine,
      newData: () async {
        final dir = await Directory.systemTemp.createTemp('cellar_idb_data_');
        return (
          FsShimDataStore(dir.path) as DataStore,
          () => dir.delete(recursive: true),
        );
      },
      outside: TempFiles(),
    ),
    [memoryEngine, sqliteEngine],
  );
}
