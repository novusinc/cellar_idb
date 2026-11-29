import 'dart:typed_data';

import 'package:cellar/cellar_lowlevel.dart';

/// A [StorageBackend] that is there at once and does its work when the one it stands
/// for has been opened: the conformance battery asks for a backend synchronously, and
/// a database takes a moment to open.
class DeferredBackend implements StorageBackend {
  /// A backend that forwards to what [inner] gives, once it does.
  DeferredBackend(this.inner);

  /// The backend, when it is open.
  final Future<StorageBackend> inner;

  @override
  Future<void> writeStream(
    String key,
    Stream<List<int>> byteStream, [
    WriteOptions options = const WriteOptions(),
  ]) async => (await inner).writeStream(key, byteStream, options);

  @override
  Future<void> write(
    String key,
    Uint8List bytes, [
    WriteOptions options = const WriteOptions(),
  ]) async => (await inner).write(key, bytes, options);

  @override
  Stream<List<int>> readStream(String key) =>
      Stream.fromFuture(inner).asyncExpand((b) => b.readStream(key));

  @override
  Future<Uint8List> read(String key) async => (await inner).read(key);

  @override
  Future<Uint8List> readRange(
    String key, {
    required int start,
    required int length,
  }) async => (await inner).readRange(key, start: start, length: length);

  @override
  Future<ObjectInfo?> head(String key) async => (await inner).head(key);

  @override
  Future<bool> exists(String key) async => (await inner).exists(key);

  @override
  Future<void> delete(String key) async => (await inner).delete(key);

  @override
  Future<void> deletePrefix(String prefix) async =>
      (await inner).deletePrefix(prefix);

  @override
  Future<List<ObjectInfo>> list(String prefix) async =>
      (await inner).list(prefix);

  @override
  Future<void> copy(String sourceKey, String destKey) async =>
      (await inner).copy(sourceKey, destKey);

  @override
  Future<void> updateMetadata(
    String key, {
    String? contentType,
    Map<String, String> metadata = const {},
  }) async => (await inner).updateMetadata(
    key,
    contentType: contentType,
    metadata: metadata,
  );

  @override
  Future<MaterializedFile> materialize(
    String key, {
    bool decrypt = true,
    bool exclusive = false,
  }) async =>
      (await inner).materialize(key, decrypt: decrypt, exclusive: exclusive);

  @override
  Future<void> dispose() async => (await inner).dispose();
}
