import 'dart:convert';

import 'package:grove_crdt/grove_crdt.dart';
import 'package:test/test.dart';

import 'support/fixture.dart';
import 'support/json_equivalent.dart';

typedef Json = Map<String, Object?>;

/// A field's CRDT state, as the wire carries it.
Object? stateOf(FieldState fs) {
  final j = jsonDecode(encodeWire(fs.toJson())) as Json;
  return switch (fs.type) {
    CrdtType.lww => j['value'],
    CrdtType.counter => j['counter_state'],
    CrdtType.set => j['set_state'],
    CrdtType.list => j['list_state'],
    CrdtType.document => j['doc_state'],
    CrdtType.text => j['text_state'],
    CrdtType.none => null,
  };
}

/// A peer picks the names in a change, and some of them (`constructor`,
/// `__proto__`) mean something to a JavaScript object. They are names like
/// any other here. Written by the Go tests (TestInheritedNames_GoldenFixture).
void main() {
  final cases = (jsonDecode(
    readFixture('../crdt/testdata/inherited_names_golden.json'),
  ) as List<Object?>).cast<Json>();

  test('has fixtures', () => expect(cases.length, greaterThan(50)));

  for (final c in cases) {
    test(c['name']! as String, () async {
      final changes = [
        for (final j in c['changes']! as List<Object?>)
          ChangeRecord.fromJson(j),
      ];
      final states = c['states']! as Json;
      final values = c['values']! as Json;
      final ChangeRecord(:table, :pk) = changes.first;

      void check(CrdtStore s) {
        final doc = s.getDocument(table, pk)!;
        final fields = s.exportTable(table)[pk]!.fields;
        expect(fields.keys.toSet(), states.keys.toSet());
        for (final f in states.keys) {
          final state = stateOf(fields[f]!);
          expect(
            jsonEquivalent(states[f], state),
            isTrue,
            reason: '$f state: ${jsonEncode(state)}',
          );
          expect(
            jsonEquivalent(values[f], jsonDecode(jsonEncode(doc[f]))),
            isTrue,
            reason: '$f value: ${doc[f]}',
          );
        }
      }

      CrdtStore newStore() => CrdtStore(
        'me',
        HybridClock('me', nowMs: () => 1000),
        persistDebounce: Duration.zero,
      );
      check(newStore()..applyChanges(changes));
      check(newStore()..applyChanges([...changes.reversed, ...changes]));

      final source = newStore()..applyChanges(changes);
      final copy = newStore()..importState(source.exportState());
      check(copy);
    });
  }
}
