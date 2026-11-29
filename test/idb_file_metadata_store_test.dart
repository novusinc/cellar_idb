import 'support/engines.dart';
import 'support/engines_io.dart';
import 'support/store_battery.dart';

void main() {
  forEachEngine(runStoreBattery, [memoryEngine, sqliteEngine]);
}
