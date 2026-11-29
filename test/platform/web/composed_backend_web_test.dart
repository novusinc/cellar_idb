@TestOn('browser')
library;

import 'dart:math';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_test/cellar_test.dart';
import 'package:idb_shim/idb_browser.dart';
import 'package:test/test.dart';

import '../../support/deferred_backend.dart';

/// The contract every `StorageBackend` passes, over bytes in the browser's OPFS and
/// records in its IndexedDB: the pair the web store is made of.
void main() {
  final cleanUps = <Future<void> Function()>[];
  tearDownAll(() async {
    for (final cleanUp in cleanUps) {
      await cleanUp();
    }
  });
  runStorageBackendConformance(
    'ComposedBackend, OPFS and IndexedDB',
    supportsMaterialize: true,
    create: () => DeferredBackend(() async {
      final id = Random().nextInt(0x7fffffff);
      final databaseName = 'cidb_$id.db';
      final factory = idbFactoryNative;
      await factory.deleteDatabase(databaseName);
      final metadata = await IdbFileMetadataStore.open(factory, databaseName);
      final data = OpfsDataStore('cidb_$id');
      cleanUps.add(() async {
        await metadata.close();
        await factory.deleteDatabase(databaseName);
        await data.deletePrefix('');
        await data.dispose();
      });
      return ComposedBackend.open(
        partition: 'files',
        data: data,
        metadata: metadata,
      );
    }()),
  );
}
