import 'dart:convert';

import 'package:grove_crdt/grove_crdt.dart';
import 'package:test/test.dart';

import 'support/fixture.dart';
import 'support/json_equivalent.dart';

/// Damaged lists, texts and documents that a peer stored under a name that
/// means something to a JavaScript object. Written by the Go tests
/// (TestMalformedNames_GoldenFixture).
void main() {
  final cases = (jsonDecode(
    readFixture('../crdt/testdata/malformed_names_golden.json'),
  ) as List<Object?>).cast<Map<String, Object?>>();

  test('has fixtures', () => expect(cases, hasLength(36)));

  for (final c in cases) {
    test(c['name']! as String, () {
      final changes = [
        for (final j in c['changes']! as List<Object?>)
          ChangeRecord.fromJson(j),
      ];
      final field = changes.first.field;
      CrdtStore newStore() => CrdtStore(
        'me',
        HybridClock('me', nowMs: () => 1000),
        persistDebounce: Duration.zero,
      );
      void check(CrdtStore s) {
        final value = jsonDecode(jsonEncode(s.getDocument('t', '1')![field]));
        expect(jsonEquivalent(c['value'], value), isTrue, reason: '$value');
      }

      final store = newStore()..applyChanges(changes);
      check(store);
      check(newStore()..importState(store.exportState()));
    });
  }
}
