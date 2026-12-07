import 'dart:io';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_test/cellar_test.dart';
import 'package:test/test.dart';

import 'support/deferred_backend.dart';
import 'support/engines.dart';
import 'support/engines_io.dart';

/// The contract every `StorageBackend` passes, over bytes in files and records in each
/// engine: what a backend built from this package must do exactly as the file system
/// backend does.
void main() {
  for (final engine in [memoryEngine, sqliteEngine]) {
    final cleanUps = <Future<void> Function()>[];
    tearDownAll(() async {
      for (final cleanUp in cleanUps) {
        await cleanUp();
      }
    });
    runStorageBackendConformance(
      'ComposedBackend, files and ${engine.name}',
      supportsMaterialize: true,
      create: () => DeferredBackend(() async {
        final (factory, cleanUp) = await engine.create();
        final dir = await Directory.systemTemp.createTemp('cellar_idb_data_');
        final metadata = await IdbFileMetadataStore.open(factory, 'meta.db');
        cleanUps.add(() async {
          await metadata.close();
          await cleanUp();
          if (dir.existsSync()) await dir.delete(recursive: true);
        });
        return ComposedBackend.open(
          partition: 'files',
          data: FsShimDataStore(dir.path),
          metadata: metadata,
        );
      }()),
    );
  }
}
