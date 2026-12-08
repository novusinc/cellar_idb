import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:cellar/cellar_lowlevel.dart';
import 'package:cellar_idb/cellar_idb.dart';
import 'package:cellar_idb/cellar_idb_sqlite.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart'
    show databaseFactoryFfi, sqfliteFfiInit;
import 'package:test/test.dart';

import 'support/in_sync.dart';
import 'support/kill_ops_child.dart' show content;

/// What the database does when the process is killed (SIGKILL: nothing runs, nothing
/// is flushed) in the middle of a commit and in the middle of a repair. SQLite's
/// transactions are what make it come back whole, and these tests are what say so.
void main() {
  late Directory dir;

  setUpAll(sqfliteFfiInit);
  setUp(
    () async => dir = await Directory.systemTemp.createTemp('cellar_idb_kill_'),
  );
  tearDown(() => dir.delete(recursive: true));

  /// A condition on the child's lines: [n] operations have been acknowledged.
  bool Function(String line) acknowledged(int n) {
    var seen = 0;
    return (line) => line.startsWith('a ') && ++seen >= n;
  }

  /// Starts the child and waits for the line [until] says, then kills it dead.
  Future<List<String>> runAndKill(
    String mode,
    bool Function(String line) until, {
    Duration after = Duration.zero,
    String script = 'test/support/kill_child.dart',
  }) async {
    final process = await Process.start(Platform.resolvedExecutable, [
      'run',
      script,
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
    'a repair lock held by a process that is killed is free at once',
    () async {
      // RepairLock's promise: no lock outlives its holder, with no timer.
      final process = await Process.start(Platform.resolvedExecutable, [
        'run',
        'test/support/kill_child.dart',
        dir.path,
        'hold-lock',
      ]);
      unawaited(process.stderr.drain<void>());
      await process.stdout
          .transform(utf8.decoder)
          .transform(const LineSplitter())
          .firstWhere((line) => line == 'held')
          .timeout(const Duration(minutes: 2));
      final lock = FileRepairLock(dir.path);
      expect(
        await lock.run(
          'partition',
          until: Future<void>.delayed(const Duration(milliseconds: 300)),
          () async => true,
        ),
        isNull,
        reason: 'held by the other process the whole time it waited',
      );
      process.kill(ProcessSignal.sigkill);
      await process.exitCode;
      final watch = Stopwatch()..start();
      expect(
        await lock.run('partition', until: Completer<void>().future, () async {
          return true;
        }),
        isTrue,
      );
      expect(watch.elapsed, lessThan(const Duration(seconds: 2)));
    },
    skip: Platform.isWindows ? 'no SIGKILL' : null,
  );

  test(
    'a kill in the middle of a transaction is rolled back at the next open, and the database is kept',
    () async {
      await runAndKill('mid-transaction', (l) => l == 'in the middle');
      expect(
        File('${dir.path}/meta/meta.db-journal').existsSync(),
        isTrue,
        reason: 'a hot journal was left',
      );
      final opened = await reopen();
      // Not set aside for a database it is not: SQLite rolled the journal back.
      expect(opened.isNew, isFalse, reason: opened.events.join('; '));
      expect(opened.events, isEmpty);
      expect(await opened.store.count('files'), 20);
      expect(await opened.store.check(), isEmpty);
      await opened.store.close();
    },
    skip: Platform.isWindows ? 'no SIGKILL' : null,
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
      expect(opened.isNew, isFalse, reason: opened.events.join('; '));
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
    'kills in the middle of writes, overwrites and deletes of files: every open finds the files and the records in sync',
    () async {
      // Six lives of one cache, each killed at a different moment.
      var leftToFinish = 0;
      for (var life = 1; life <= 6; life++) {
        final lines = await runAndKill(
          '$life',
          // Not before it has acknowledged some work (a slow machine starts slowly: on
          // a hosted runner the first life was killed before it had done any), and then
          // at a different moment each life.
          acknowledged(20),
          after: Duration(milliseconds: 100 + life * 80),
          script: 'test/support/kill_ops_child.dart',
        );
        final opened = await reopen();
        expect(opened.isNew, isFalse, reason: opened.events.join('; '));
        final data = FsShimDataStore('${dir.path}/data');
        leftToFinish +=
            (await opened.store.owedOperations('files')).length +
            (await data.listStaged()).length;
        // The open finishes what the dead process owed.
        final backend = await ComposedBackend.open(
          partition: 'files',
          data: data,
          metadata: opened.store,
        );

        // Every object's bytes are those of the version its record names.
        final records = {
          for (final info in await backend.list('')) info.key: info,
        };
        for (final info in records.values) {
          final v = int.parse(info.metadata['v']!);
          expect(await backend.read(info.key), content(v), reason: info.key);
        }
        // An operation that was acknowledged, with nothing started on its key after
        // it, is exactly what is there.
        final lastStarted = <String, String>{};
        final lastAcked = <String, String>{};
        for (final line in lines) {
          final parts = line.split(' ');
          if (parts.length < 3) continue;
          (parts[0] == 's' ? lastStarted : lastAcked)[parts[2]] = parts
              .sublist(1)
              .join(' ');
        }
        var settledKeys = 0;
        for (final entry in lastAcked.entries) {
          if (lastStarted[entry.key] != entry.value) continue;
          settledKeys++;
          final parts = entry.value.split(' ');
          if (parts[0] == 'd') {
            expect(
              records.containsKey(entry.key),
              isFalse,
              reason: entry.value,
            );
          } else {
            expect(
              records[entry.key]?.metadata['v'],
              parts[2],
              reason: entry.value,
            );
          }
        }
        expect(lines.where((l) => l.startsWith('a ')), isNotEmpty);
        expect(settledKeys, greaterThan(0));
        await backend.dispose();
        await expectInSync(data, opened.store);
        await opened.store.close();
      }
      expect(
        leftToFinish,
        greaterThan(0),
        reason: 'no kill landed in the middle of anything',
      );
    },
    skip: Platform.isWindows ? 'no SIGKILL' : null,
    timeout: const Timeout(Duration(minutes: 5)),
  );

  test(
    'a kill during a repair leaves what it had done, and the next run goes on from there',
    () async {
      // Killed after a few pages.
      await runAndKill('repair', (l) => l == 'page 2000');
      var opened = await reopen();
      expect(opened.isNew, isFalse, reason: opened.events.join('; '));
      final stopped = await opened.store.repairState('files');
      expect(stopped.done, isFalse);
      expect(stopped.cursor, isNotNull);
      // Each page is one transaction: the records, the totals and how far it got
      // agree, whatever page the kill landed in.
      final records = await opened.store.count('files');
      expect(records, stopped.soFar.added);
      expect(records, inInclusiveRange(2000, 39999));
      expect(await opened.store.totalBytes(partition: 'files'), records * 3);
      expect(await opened.store.check(), isEmpty);
      await opened.store.close();

      // The next life of the application finishes it, without starting over.
      final lines = await runAndKill('repair', (l) => l == 'repaired');
      final firstPage = int.parse(
        lines.firstWhere((l) => l.startsWith('page ')).substring(5),
      );
      expect(
        firstPage,
        greaterThan(records),
        reason: 'it went on, it did not restart',
      );
      opened = await reopen();
      final state = await opened.store.repairState('files');
      expect(state.done, isTrue);
      expect(state.soFar.added, 40000);
      expect(await opened.store.count('files'), 40000);
      expect(await opened.store.check(), isEmpty);
      await opened.store.close();
    },
    skip: Platform.isWindows ? 'no SIGKILL' : null,
    timeout: const Timeout(Duration(minutes: 5)),
  );
}
