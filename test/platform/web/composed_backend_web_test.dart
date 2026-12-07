@TestOn('browser')
library;

import 'dart:math';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_test/cellar_test.dart';
import 'package:idb_shim/idb_browser.dart';
import 'package:test/test.dart';

import '../../support/deferred_backend.dart';

/// The contract every `StorageBackend` passes, over bytes in the browser's OPFS and
/// records in its IndexedDB: the pair the web store is made of.
void main() {
  test(
    'a file elsewhere in the file system is moved in, with a record',
    () async {
      final id = Random().nextInt(0x7fffffff);
      final databaseName = 'cidb_import_$id.db';
      await idbFactoryNative.deleteDatabase(databaseName);
      final metadata = await IdbFileMetadataStore.open(
        idbFactoryNative,
        databaseName,
      );
      final data = FsShimDataStore('cidb_import_$id');
      final elsewhere = FsShimDataStore('cidb_import_${id}_elsewhere');
      final backend = await ComposedBackend.open(
        partition: 'files',
        data: data,
        metadata: metadata,
      );
      addTearDown(() async {
        await backend.dispose();
        await metadata.close();
        await idbFactoryNative.deleteDatabase(databaseName);
        await data.deletePrefix('');
        await elsewhere.deletePrefix('');
      });
      final bytes = Uint8List.fromList(List.generate(500, (i) => i & 0xff));
      await elsewhere.write('download', bytes);

      await backend.importFile(
        'k',
        'cidb_import_${id}_elsewhere/download',
        move: true,
      );

      expect(await backend.read('k'), bytes);
      expect((await backend.head('k'))!.size, bytes.length);
      expect(await elsewhere.exists('download'), isFalse);
    },
  );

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
      final data = FsShimDataStore('cidb_$id');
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
