import 'dart:async';
import 'dart:math';
import 'dart:typed_data';

import 'package:cellar_idb/src/checksum.dart';
import 'package:cellar_idb/src/grouped.dart';
import 'package:test/test.dart';

/// The CRC-32 one bit at a time, as the standard defines it: slow, and plainly right.
int referenceCrc32(List<int> bytes) {
  var c = 0xffffffff;
  for (final byte in bytes) {
    c ^= byte & 0xff;
    for (var k = 0; k < 8; k++) {
      c = (c & 1) != 0 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    }
  }
  return (c ^ 0xffffffff) & 0xffffffff;
}

/// What runs the same on every platform: the checksum and the grouping of transactions.
/// Run on the VM and in a browser, where integers are JavaScript numbers and a slip in
/// a 32-bit operation shows.
void runHelpersBattery() {
  group('Checksum', () {
    test('is the CRC-32 of zip, gzip and zlib', () {
      expect(
        Checksum.of(Uint8List.fromList('123456789'.codeUnits)),
        0xcbf43926,
      );
      expect(Checksum.of(Uint8List(0)), 0);
      expect(Checksum.of(Uint8List.fromList([0])), 0xd202ef8d);
    });

    test('agrees with the bit-by-bit definition, at every length up to 64', () {
      final random = Random(1);
      for (var n = 0; n <= 64; n++) {
        final bytes = Uint8List.fromList([
          for (var i = 0; i < n; i++) random.nextInt(256),
        ]);
        expect(Checksum.of(bytes), referenceCrc32(bytes), reason: 'length $n');
      }
    });

    test('of a stream in chunks of any length is that of the whole', () {
      final random = Random(2);
      final whole = Uint8List.fromList([
        for (var i = 0; i < 100003; i++) random.nextInt(256),
      ]);
      final expected = referenceCrc32(whole);
      for (var round = 0; round < 20; round++) {
        final sum = Checksum();
        var at = 0;
        while (at < whole.length) {
          final n = min(1 + random.nextInt(1000), whole.length - at);
          sum.add(Uint8List.sublistView(whole, at, at + n));
          at += n;
        }
        expect(sum.value, expected);
      }
    });

    test('summed in slices, a large buffer has the sum of the whole', () async {
      final random = Random(3);
      for (final n in [10, 256 * 1024, 256 * 1024 + 1, 1000003]) {
        final bytes = Uint8List.fromList([
          for (var i = 0; i < n; i++) random.nextInt(256),
        ]);
        expect(
          await Checksum.ofInSlices(bytes),
          Checksum.of(bytes),
          reason: '$n',
        );
      }
    });

    test('takes a plain list of ints as a chunk, not only bytes', () {
      final bytes = [for (var i = 0; i < 37; i++) (i * 7) & 0xff];
      expect(Checksum.of(bytes), referenceCrc32(bytes));
    });

    test('tells apart two files of the same size that differ by one byte', () {
      final a = Uint8List(4096);
      final b = Uint8List(4096)..[2048] = 1;
      expect(Checksum.of(a), isNot(Checksum.of(b)));
    });
  });

  group('Grouped', () {
    test(
      'runs one that arrives alone at once, and those that arrive while it runs together next',
      () async {
        final groups = <List<int>>[];
        final release = Completer<void>();
        late final Grouped<int, int> grouped;
        grouped = Grouped((items) async {
          groups.add(items);
          if (groups.length == 1) await release.future;
          return [for (final i in items) i * 10];
        }, eachAloneOnFailure: true);
        final first = grouped.add(1);
        final later = [grouped.add(2), grouped.add(3), grouped.add(4)];
        await Future<void>.delayed(Duration.zero);
        expect(groups, [
          [1],
        ]);
        release.complete();
        expect(await first, 10);
        expect(await Future.wait(later), [20, 30, 40]);
        expect(groups, [
          [1],
          [2, 3, 4],
        ]);
      },
    );

    test(
      'gives each item of a group that fails another try alone, so only the one that fails alone fails',
      () async {
        final runs = <List<int>>[];
        final release = Completer<void>();
        final grouped = Grouped<int, int>((items) async {
          runs.add(items);
          if (runs.length == 1) await release.future;
          if (items.contains(3)) throw StateError('3 cannot be run');
          return items;
        }, eachAloneOnFailure: true);
        final first = grouped.add(1);
        final results = [
          for (final i in [2, 3, 4])
            grouped.add(i).then<Object>((v) => v, onError: (Object e) => e),
        ];
        release.complete();
        await first;
        final settled = await Future.wait(results);
        expect(settled[0], 2);
        expect(settled[1], isA<StateError>());
        expect(settled[2], 4);
        expect(runs, [
          [1],
          [2, 3, 4],
          [2],
          [3],
          [4],
        ]);
      },
    );

    test(
      'without another try, gives each item of a group that fails the group\'s error',
      () async {
        final release = Completer<void>();
        var runs = 0;
        final grouped = Grouped<int, int>((items) async {
          if (++runs == 1) await release.future;
          if (items.length > 1) throw StateError('the group failed');
          return items;
        }, eachAloneOnFailure: false);
        final first = grouped.add(1);
        final a = grouped
            .add(2)
            .then<Object>((v) => v, onError: (Object e) => e);
        final b = grouped
            .add(3)
            .then<Object>((v) => v, onError: (Object e) => e);
        release.complete();
        await first;
        expect(await a, isA<StateError>());
        expect(await b, isA<StateError>());
        expect(runs, 2);
      },
    );
  });
}
