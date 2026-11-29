import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;
import 'package:test/test.dart';

/// What the database does when the process is killed (SIGKILL: nothing runs, nothing
/// is flushed) in the middle of a commit and in the middle of a rebuild. SQLite's
/// transactions are what make it come back whole, and these tests are what say so.
void main() {
  late Directory dir;

  setUpAll(sqfliteFfiInit);
  setUp(
    () async => dir = await Directory.systemTemp.createTemp('cellar_idb_kill_'),
  );
  tearDown(() => dir.delete(recursive: true));

  /// Starts the child and waits for the line [until] says, then kills it dead.
  Future<List<String>> runAndKill(
    String mode,
    bool Function(String line) until, {
    Duration after = Duration.zero,
  }) async {
    final process = await Process.start(Platform.resolvedExecutable, [
      'run',
      'test/support/kill_child.dart',
      dir.path,
      mode,
    ]);
    final lines = <String>[];
    final reached = Completer<void>();
    process.stdout
        .transform(utf8.decoder)
        .transform(const LineSplitter())
        .listen((line) {
          lines.add(line);
          if (!reached.isCompleted && until(line)) reached.complete();
        });
    unawaited(process.stderr.drain<void>());
    await reached.future.timeout(const Duration(minutes: 2));
    await Future<void>.delayed(after);
    process.kill(ProcessSignal.sigkill);
    await process.exitCode;
    return lines;
  }

  Future<OpenedMetadata> reopen() => openSqliteMetadataStore(
    factory: databaseFactoryFfi,
    directory: dir.path,
    name: 'meta.db',
  );

  test(
    'a kill during commits loses none that was acknowledged, and the totals agree',
    () async {
      final lines = await runAndKill('commit', (l) => l == 'committed 60');
      final acknowledged = lines
          .where((l) => l.startsWith('committed '))
          .map((l) => int.parse(l.substring(10)))
          .toList();
      final opened = await reopen();
      expect(opened.needsRebuild, isFalse, reason: opened.events.join('; '));
      final records = await opened.store.list('files', '');
      final keys = records.map((r) => r.key).toSet();
      for (final i in acknowledged) {
        expect(keys, contains('k$i'));
      }
      // A commit that was not acknowledged may or may not be there, but the totals
      // are those of what is.
      expect(
        await opened.store.totalBytes(partition: 'files'),
        records.fold<int>(0, (sum, r) => sum + r.size),
      );
      expect(await opened.store.count('files'), records.length);
      expect(await opened.store.check(), isEmpty);
      await opened.store.close();
    },
    skip: Platform.isWindows ? 'no SIGKILL' : null,
  );

  test(
    'a kill during a rebuild leaves the records as they were, or the rebuilt ones, never half',
    () async {
      await runAndKill(
        'rebuild',
        (l) => l == 'ready',
        after: const Duration(milliseconds: 150),
      );
      final opened = await reopen();
      expect(opened.needsRebuild, isFalse, reason: opened.events.join('; '));
      final records = await opened.store.list('files', '');
      expect(
        records.length,
        anyOf(5, 40000),
        reason: 'the rebuild is one transaction',
      );
      expect(
        await opened.store.totalBytes(partition: 'files'),
        records.fold<int>(0, (sum, r) => sum + r.size),
      );
      expect(await opened.store.check(), isEmpty);
      await opened.store.close();
    },
    skip: Platform.isWindows ? 'no SIGKILL' : null,
  );
}
