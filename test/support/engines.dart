import 'package:idb_shim/idb_shim.dart';
import 'package:test/test.dart';

/// A way to get a fresh database factory, and what to call when the test is over.
class Engine {
  /// An engine named [name].
  const Engine(this.name, this.create);

  /// What the test group is called.
  final String name;

  /// A new, empty factory, and what to call when the test is over.
  final Future<(IdbFactory, Future<void> Function())> Function() create;
}

/// idb_shim's own engine, in memory (sembast): what every other package's tests use.
final Engine memoryEngine = Engine('memory', () async {
  return (newIdbFactoryMemory(), () async {});
});

/// Runs [body] once per engine, each in a group of its own.
void forEachEngine(void Function(Engine engine) body, List<Engine> engines) {
  for (final engine in engines) {
    group(engine.name, () => body(engine));
  }
}
