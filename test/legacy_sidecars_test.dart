/// A directory written by cellar's `FileSystemBackend`, opened with a `ComposedBackend`:
/// each object has a `.meta.json` sidecar beside it, which this package does not read. It
/// takes them for objects. The open says so.
@TestOn('vm')
library;

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:test/test.dart';

import 'support/engines.dart';

void main() {
  late Directory dir;
  late IdbFileMetadataStore store;
  final errors = <Object>[];

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('cellar_idb_sidecars_');
    final (factory, _) = await memoryEngine.create();
    store = await IdbFileMetadataStore.open(factory, 'meta.db');
    errors.clear();
  });

  tearDown(() async {
    await store.close();
    if (dir.existsSync()) await dir.delete(recursive: true);
  });

  Future<ComposedBackend> open() => ComposedBackend.open(
    partition: 'files',
    data: FsShimDataStore(dir.path),
    metadata: store,
    onError: (error, stackTrace) => errors.add(error),
  );

  List<LegacySidecarsFound> reported() =>
      errors.whereType<LegacySidecarsFound>().toList();

  test('a directory the file system backend wrote is reported, and left as it '
      'was', () async {
    final old = FileSystemBackend(dir.path);
    await old.write(
      'a',
      Uint8List(100),
      const WriteOptions(contentType: 'image/png', metadata: {'k': 'v'}),
    );
    await old.write(
      'sub/b',
      Uint8List(50),
      const WriteOptions(metadata: {'k': 'w'}),
    );
    await old.write('plain', Uint8List(10)); // no metadata: no sidecar
    await old.dispose();

    final backend = await open();
    await backend.repaired;

    expect(reported(), hasLength(1), reason: 'told once, not once a sidecar');
    final found = reported().single;
    expect(found.partition, 'files');
    expect(found.count, 2);
    expect(['a.meta.json', 'sub/b.meta.json'], contains(found.example));
    expect(found.toString(), contains('FileSystemBackend'));
    expect(
      File('${dir.path}/a.meta.json').existsSync(),
      isTrue,
      reason: 'a report deletes nothing',
    );
    await backend.dispose();
  });

  test('a directory this package wrote is not reported, and neither is a key '
      'that only looks like a sidecar', () async {
    var backend = await open();
    await backend.write('x', Uint8List(10));
    // A real key of its own, whose body is not a sidecar's JSON.
    await backend.write(
      'x.meta.json',
      Uint8List.fromList(utf8.encode('hello')),
    );
    // JSON, and beside a body, but not what FileSystemBackend writes.
    await backend.write('y', Uint8List(10));
    await backend.write(
      'y.meta.json',
      Uint8List.fromList(utf8.encode('{"size": 1}')),
    );
    await backend.dispose();

    backend = await open(); // the sweep at this open lists them all
    await backend.repaired;
    await backend.checked;

    expect(reported(), isEmpty);
    await backend.dispose();
  });
}
