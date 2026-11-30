import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:test/test.dart';

import 'support/backend_battery.dart';
import 'support/engines.dart';
import 'support/engines_io.dart';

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
          FileDataStore(dir.path) as DataStore,
          () => dir.delete(recursive: true),
        );
      },
      outside: _TempFiles(),
    ),
    [memoryEngine, sqliteEngine],
  );
}

/// Files in the system's temp folder, for imports.
class _TempFiles implements OutsideFiles {
  @override
  Future<String> create(Uint8List bytes) async {
    final dir = await Directory.systemTemp.createTemp('cellar_idb_import_');
    addTearDown(() => dir.delete(recursive: true));
    final file = File('${dir.path}/source')..writeAsBytesSync(bytes);
    return file.path;
  }

  @override
  Future<bool> exists(String path) => File(path).exists();
}
