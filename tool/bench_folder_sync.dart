// A prototype of flushing a folder from Dart, which dart:io cannot do (its File.open
// refuses a directory with EISDIR): open(2) the folder read only, fsync(2) it, close(2).
// On Apple platforms fsync does not push through the drive's own cache; fcntl
// F_FULLFSYNC (51) does, and is measured too.
//
//   dart run tool/bench_folder_sync.dart <iterations>
//
// Measured on macOS (APFS, Apple M1 Pro), per write: a file fsync and a rename 0.24 ms;
// with an fsync of both folders 0.27 ms; with F_BARRIERFSYNC of both 1.36 ms; with
// F_FULLFSYNC of both 10.8 ms.
import 'dart:ffi';
import 'dart:io';
import 'dart:typed_data';

final DynamicLibrary _libc = Platform.isMacOS || Platform.isIOS
    ? DynamicLibrary.process()
    : DynamicLibrary.open(Platform.isAndroid ? 'libc.so' : 'libc.so.6');

final int Function(Pointer<Uint8>, int) _open = _libc
    .lookupFunction<
      Int32 Function(Pointer<Uint8>, Int32),
      int Function(Pointer<Uint8>, int)
    >('open');
final int Function(int) _fsync = _libc
    .lookupFunction<Int32 Function(Int32), int Function(int)>('fsync');
final int Function(int) _close = _libc
    .lookupFunction<Int32 Function(Int32), int Function(int)>('close');
final int Function(int, int, int) _fcntl = _libc
    .lookupFunction<
      Int32 Function(Int32, Int32, Int32),
      int Function(int, int, int)
    >('fcntl');

const int _oRdonly = 0;
const int _fFullFsync = 51; // Darwin's F_FULLFSYNC.
const int _fBarrierFsync = 85; // Darwin's F_BARRIERFSYNC.

/// A C string of [s], which the caller frees with [_free]. Allocated with calloc
/// through the C library, to need nothing but dart:ffi.
final Pointer<Void> Function(int, int) _calloc = _libc
    .lookupFunction<
      Pointer<Void> Function(IntPtr, IntPtr),
      Pointer<Void> Function(int, int)
    >('calloc');
final void Function(Pointer<Void>) _free = _libc
    .lookupFunction<Void Function(Pointer<Void>), void Function(Pointer<Void>)>(
      'free',
    );

Pointer<Uint8> _cString(String s) {
  final bytes = Uint8List.fromList([...s.codeUnits, 0]);
  final p = _calloc(bytes.length, 1).cast<Uint8>();
  p.asTypedList(bytes.length).setAll(0, bytes);
  return p;
}

/// Flushes the folder at [path]: its entries (names created, renamed, removed) reach
/// the disk. With [full] on Apple platforms, through the drive's cache as well.
void syncDirectory(String path, {bool full = false, bool barrier = false}) {
  final name = _cString(path);
  try {
    final fd = _open(name, _oRdonly);
    if (fd < 0) throw FileSystemException('open failed', path);
    try {
      final r = full
          ? _fcntl(fd, _fFullFsync, 0)
          : barrier
          ? _fcntl(fd, _fBarrierFsync, 0)
          : _fsync(fd);
      if (r != 0) throw FileSystemException('sync failed', path);
    } finally {
      _close(fd);
    }
  } finally {
    _free(name.cast());
  }
}

void main(List<String> args) {
  final n = args.isEmpty ? 200 : int.parse(args[0]);
  final root = Directory.systemTemp.createTempSync('dirsync_');
  final staged = Directory('${root.path}/.staged')..createSync();
  final keys = Directory('${root.path}/keys')..createSync();
  final body = Uint8List(4096);
  try {
    // Opening a folder through dart:io is refused: the reason for this file.
    try {
      File(root.path).openSync();
      stdout.writeln('dart:io opened a folder');
    } on FileSystemException catch (e) {
      stdout.writeln('dart:io refuses a folder: ${e.osError?.message}');
    }

    double run(String label, void Function(int i) afterRename) {
      final watch = Stopwatch()..start();
      for (var i = 0; i < n; i++) {
        final f = File('${staged.path}/s$i');
        final raf = f.openSync(mode: FileMode.write)
          ..writeFromSync(body)
          ..flushSync(); // fsync of the file's bytes, as staging does
        raf.closeSync();
        f.renameSync('${keys.path}/k$i'); // the promotion
        afterRename(i);
      }
      final perOp = watch.elapsedMicroseconds / n / 1000;
      stdout.writeln(
        '${label.padRight(52)} ${perOp.toStringAsFixed(2)} ms a write',
      );
      for (final e in keys.listSync()) {
        e.deleteSync();
      }
      return perOp;
    }

    run('file fsync, rename (what is done now)', (_) {});
    run('… then fsync both folders', (_) {
      syncDirectory(staged.path);
      syncDirectory(keys.path);
    });
    if (Platform.isMacOS || Platform.isIOS) {
      run('… then F_BARRIERFSYNC both folders (Apple)', (_) {
        syncDirectory(staged.path, barrier: true);
        syncDirectory(keys.path, barrier: true);
      });
      run('… then F_FULLFSYNC both folders (Apple)', (_) {
        syncDirectory(staged.path, full: true);
        syncDirectory(keys.path, full: true);
      });
    }
  } finally {
    root.deleteSync(recursive: true);
  }
}
