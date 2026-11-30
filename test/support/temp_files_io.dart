import 'dart:io';
import 'dart:typed_data';

import 'package:test/test.dart';

import 'backend_battery.dart' show OutsideFiles;

/// Files in the system's temp folder, outside any data store: what an import takes, on
/// the VM. Each is deleted when its test is over.
class TempFiles implements OutsideFiles {
  @override
  Future<String> create(Uint8List bytes) async {
    final dir = await Directory.systemTemp.createTemp('cellar_idb_import_');
    addTearDown(() => dir.delete(recursive: true));
    final file = File('${dir.path}/source')..writeAsBytesSync(bytes);
    return file.path;
  }

  @override
  Future<bool> exists(String path) => File(path).exists();

  @override
  Future<Uint8List> read(String path) => File(path).readAsBytes();
}
