@TestOn('browser')
library;

import 'dart:js_interop';
import 'dart:math';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:idb_shim/idb_browser.dart';
import 'package:test/test.dart';
import 'package:web/web.dart' as web;

import '../../support/scenarios.dart';

/// The scenarios over the browser's OPFS and IndexedDB, as two tabs of one origin see
/// them: two connections to one database, two data stores over one folder. A browser
/// has no database file to damage, no snapshot yet, and no paths to import from, so
/// those steps of a seed do nothing here.
///
/// The seeds are the VM's. A browser test cannot read the environment, so to run more,
/// raise [seeds] (30 take about two and a half minutes).
void main() {
  runScenarios(seeds, () async => _BrowserPlatform());
}

/// How many seeds run, from the first.
const int seeds = 6;

/// One OPFS folder and one IndexedDB database, named for the seed's run.
class _BrowserPlatform implements ScenarioPlatform {
  _BrowserPlatform() : _name = 'cidb_scenario_${Random().nextInt(1 << 30)}' {
    files = FsShimDataStore(_name);
  }

  final String _name;

  @override
  late final DataStore files;

  String get _database => '$_name.db';

  /// Whether the next open makes the database: at first, and after a delete.
  bool _made = true;

  @override
  DataStore openData() => FsShimDataStore(_name);

  @override
  Future<OpenedTab> openFirst(DateTime Function() now) async {
    final store = await IdbFileMetadataStore.open(
      idbFactoryNative,
      _database,
      now: now,
    );
    final isNew = _made;
    _made = false;
    return OpenedTab(store, isNew: isNew);
  }

  @override
  Future<IdbFileMetadataStore> openOther(DateTime Function() now) =>
      IdbFileMetadataStore.open(idbFactoryNative, _database, now: now);

  @override
  Future<void> deleteDatabase() async {
    await idbFactoryNative.deleteDatabase(_database);
    _made = true;
  }

  @override
  Future<bool> corruptDatabase() async => false;

  @override
  Future<bool> deleteSnapshot() async => false;

  @override
  Future<String?> newImport(int v, Uint8List bytes) async => null;

  @override
  Future<Uint8List?> readStaged(String id) async {
    try {
      final root = await web.window.navigator.storage.getDirectory().toDart;
      final store = await root.getDirectoryHandle(_name).toDart;
      final staged = await store.getDirectoryHandle('.cellar_staged').toDart;
      final file = await (await staged.getFileHandle(id).toDart)
          .getFile()
          .toDart;
      return (await file.arrayBuffer().toDart).toDart.asUint8List();
    } on Object {
      return null;
    }
  }

  @override
  Future<void> dispose() async {
    await files.deletePrefix('');
    await files.dispose();
    await idbFactoryNative.deleteDatabase(_database);
  }
}
