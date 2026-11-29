import 'package:idb_shim/idb_browser.dart';

import 'engines.dart';

/// The browser's own IndexedDB, through idb_shim. The database the tests use is
/// deleted when each is over.
final Engine nativeEngine = Engine('indexeddb', () async {
  final factory = idbFactoryNative;
  await factory.deleteDatabase('meta.db');
  return (factory, () => factory.deleteDatabase('meta.db'));
});
