import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:test/test.dart';

/// What the journal promises once an open has finished: every record of [partition]
/// has a file of its size at its key, every file has a record, nothing is staged,
/// nothing is owed, and the totals are those of the records.
Future<void> expectInSync(
  DataStore data,
  IdbFileMetadataStore metadata, {
  String partition = 'files',
}) async {
  final records = {
    for (final info in await metadata.list(partition, '')) info.key: info.size,
  };
  final files = {
    for (final entry in await data.list('')) entry.key: entry.size,
  };
  expect(files, records, reason: 'a file for every record, of its size');
  expect(await data.listStaged(), isEmpty, reason: 'nothing is left staged');
  expect(
    await metadata.owedOperations(partition),
    isEmpty,
    reason: 'nothing is owed',
  );
  expect(
    await metadata.totalBytes(partition: partition),
    records.values.fold<int>(0, (sum, size) => sum + size),
  );
  expect(await metadata.count(partition), records.length);
  expect(await metadata.check(), isEmpty);
}
