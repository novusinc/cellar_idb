import 'dart:typed_data';

/// The metadata key under which a caller of `ComposedBackend.importFile` gives the CRC-32 of the
/// bytes it is importing, as a whole number in decimal (0 to 4294967295). The bytes of an import do
/// not pass through the backend (a move is a rename), so it cannot sum them as it does a write; a
/// caller that has read them already (to hash them, say) can give the sum, and the record keeps it
/// as it keeps one it made. **It is not trusted:** this backend has not summed those bytes, so the
/// first whole read of the object in a session checks them against it, as it checks any other,
/// and an object that disagrees goes. A value that is wrong is the caller's fault and costs the
/// object. The key is never kept as metadata, and means nothing to any call but an import.
const String crc32MetadataKey = 'cellar_idb.crc32';

/// The CRC-32 of an object's bytes (IEEE 802.3, the one zip, gzip and zlib use), kept in
/// its record so that a whole read finds bytes that are not the ones written: a file
/// torn by a power cut, or changed from outside to other bytes of the same size, which
/// nothing else would notice. Not a defence against anyone who means harm: a CRC is
/// easily forged; it finds accidents.
///
/// Pure Dart, eight bytes a step ("slicing by 8"): measured about 900 MB/s on the VM
/// (JIT and AOT, Apple M1 Pro) and 1.2 GB/s compiled to JavaScript, so 100 KB costs
/// about 0.1 ms. Fed a chunk at a time ([add]), so a stream is summed as it passes.
class Checksum {
  /// A sum of no bytes yet.
  Checksum();

  /// The sum of [bytes].
  static int of(List<int> bytes) => (Checksum()..add(bytes)).value;

  /// The sum of [bytes], a slice at a time with a turn of the event loop between: a
  /// large buffer is not summed in one block of the calling isolate (1 MB is about a
  /// millisecond here, 10 MB a dropped frame), and work begun before, a file being
  /// written, goes on meanwhile.
  static Future<int> ofInSlices(Uint8List bytes) async {
    const slice = 256 * 1024;
    if (bytes.length <= slice) return of(bytes);
    final checksum = Checksum();
    for (var at = 0; at < bytes.length; at += slice) {
      if (at > 0) await Future<void>.delayed(Duration.zero);
      final end = at + slice < bytes.length ? at + slice : bytes.length;
      checksum.add(Uint8List.sublistView(bytes, at, end));
    }
    return checksum.value;
  }

  int _crc = 0xffffffff;

  /// Adds [bytes] to the sum.
  void add(List<int> bytes) {
    final t = _table;
    var c = _crc;
    var i = 0;
    final n = bytes.length;
    while (n - i >= 8) {
      final low =
          c ^
          (bytes[i] |
              (bytes[i + 1] << 8) |
              (bytes[i + 2] << 16) |
              (bytes[i + 3] << 24));
      c =
          t[0x700 + (low & 0xff)] ^
          t[0x600 + ((low >>> 8) & 0xff)] ^
          t[0x500 + ((low >>> 16) & 0xff)] ^
          t[0x400 + ((low >>> 24) & 0xff)] ^
          t[0x300 + (bytes[i + 4] & 0xff)] ^
          t[0x200 + (bytes[i + 5] & 0xff)] ^
          t[0x100 + (bytes[i + 6] & 0xff)] ^
          t[bytes[i + 7] & 0xff];
      i += 8;
    }
    for (; i < n; i++) {
      c = t[(c ^ bytes[i]) & 0xff] ^ (c >>> 8);
    }
    _crc = c & 0xffffffff;
  }

  /// The sum of every byte added so far.
  int get value => (_crc ^ 0xffffffff) & 0xffffffff;

  /// The table of slicing by 8: for each of the eight byte positions, the CRC of every
  /// byte value at that position.
  static final Uint32List _table = () {
    final t = Uint32List(8 * 256);
    for (var n = 0; n < 256; n++) {
      var c = n;
      for (var k = 0; k < 8; k++) {
        c = (c & 1) != 0 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
      }
      t[n] = c;
    }
    for (var n = 0; n < 256; n++) {
      var c = t[n];
      for (var s = 1; s < 8; s++) {
        c = t[c & 0xff] ^ (c >>> 8);
        t[s * 256 + n] = c;
      }
    }
    return t;
  }();
}
