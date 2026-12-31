import 'dart:convert';

import 'package:grove_crdt/grove_crdt.dart';
import 'package:test/test.dart';

import 'support/fixture.dart';
import 'support/json_equivalent.dart';

/// Counter, set and document states with parts missing or null, as servers up
/// to v1.10.6 store and send them. Written by the Go tests
/// (TestMalformedState_GoldenFixture).
void main() {
  final cases = (jsonDecode(
    readFixture('../crdt/testdata/malformed_state_golden.json'),
  ) as List<Object?>).cast<Map<String, Object?>>();

  test('has fixtures', () => expect(cases, hasLength(14)));

  for (final c in cases) {
    test(c['name']! as String, () {
      final change = ChangeRecord.fromJson(c['change']);
      CrdtStore newStore() => CrdtStore(
        'me',
        HybridClock('me', nowMs: () => 1000),
        persistDebounce: Duration.zero,
      );
      void check(CrdtStore s) {
        final value = jsonDecode(jsonEncode(s.getDocument('t', '1')!['f']));
        expect(jsonEquivalent(c['value'], value), isTrue, reason: '$value');
      }

      // It is repaired on the way in, to what an upgraded server sends.
      final decoded = jsonDecode(encodeWire(change.state!.toJson()));
      expect(jsonEquivalent(c['stored'], decoded), isTrue, reason: '$decoded');

      final store = newStore()..applyChanges([change]);
      check(store);
      check(newStore()..applyChanges([change, change]));
      check(newStore()..importState(store.exportState()));
    });
  }
}
