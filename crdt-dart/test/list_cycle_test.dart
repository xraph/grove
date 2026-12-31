import 'dart:convert';

import 'package:grove_crdt/grove_crdt.dart';
import 'package:test/test.dart';

import 'support/fixture.dart';
import 'support/json_equivalent.dart';

typedef Json = Map<String, Object?>;

HLC h(int ts, [String node = 'a']) => HLC(BigInt.from(ts), 0, node);

ChangeRecord insert(int ts, String value, {HLC? after}) => ChangeRecord(
  table: 't',
  pk: '1',
  field: 'f',
  crdtType: CrdtType.list,
  hlc: h(ts),
  nodeId: 'a',
  listOp: ListOperation(
    ListOpType.insert,
    parentId: after,
    value: JsonValue(value),
  ),
);

/// A list node that is its own ancestor used to put its siblings in another
/// order than Go, and a change that would create one was applied.
void main() {
  // Written by the Go tests (TestListCycle_GoldenFixture).
  final golden = jsonDecode(
    readFixture('../crdt/testdata/list_cycle_golden.json'),
  ) as Json;
  final states = (golden['states']! as List<Object?>).cast<Json>();
  final refused = (golden['refused']! as List<Object?>).cast<Json>();

  test('has fixtures', () {
    expect(states.length, greaterThan(40));
    expect(refused.length, 9);
  });

  group('a stored list reads as Go reads it', () {
    for (final c in states) {
      test(c['name']! as String, () {
        final s = RgaListState.fromJson(c['state']);
        final ids = [
          for (final j in c['ids']! as List<Object?>) HLC.fromJson(j),
        ];
        expect(listElements(s), c['value']);
        expect(listNodeIds(s), ids);
        // Whatever order the nodes were stored in.
        final reversed = RgaListState({
          for (final e in s.nodes.entries.toList().reversed) e.key: e.value,
        });
        expect(listElements(reversed), c['value']);
        expect(listElements(mergeList(s, reversed)), c['value']);
      });
    }
  });

  group('a list change Go refuses is refused', () {
    for (final c in refused) {
      final message = c['error']! as String;
      final raw = c['change']! as Json;
      // Go decodes an op it does not know and refuses it on apply; Dart
      // refuses it as it decodes.
      if (message.contains('unknown list op')) {
        test(message, () {
          expect(() => ChangeRecord.fromJson(raw), throwsFormatException);
        });
        continue;
      }
      test(message, () {
        final bad = ChangeRecord.fromJson(raw);
        final throwsIt = throwsA(
          isA<CrdtApplyError>().having((e) => e.message, 'message', message),
        );
        expect(() => applyChange(null, bad), throwsIt);
        final local = applyChange(null, insert(1, 'kept'));
        final before = encodeWire(local.toJson());
        expect(() => applyChange(local, bad), throwsIt);
        expect(encodeWire(local.toJson()), before);
      });
    }

    test('and the store applies the rest of the batch', () {
      final errors = <Object>[];
      final store = CrdtStore(
        'me',
        HybridClock('me'),
        persistDebounce: Duration.zero,
        onError: (e, _) => errors.add(e),
      );
      final bad = ChangeRecord.fromJson(
        refused.firstWhere(
          (c) => (c['error']! as String).contains('delete missing'),
        )['change'],
      );
      store.applyChanges([insert(1, 'a'), bad, insert(6, 'b', after: h(1))]);
      expect(store.getListNodeIds('t', '1', 'f'), [h(1), h(6)]);
      expect(errors, hasLength(1));
    });

    test('and the store does not queue a delete without a node id', () {
      final store = CrdtStore(
        'me',
        HybridClock('me'),
        persistDebounce: Duration.zero,
      );
      store.insertIntoList('t', '1', 'f', 'kept');
      expect(
        () => store.deleteFromList('t', '1', 'f', HLC.zero),
        throwsA(isA<CrdtApplyError>()),
      );
      expect(store.getListNodeIds('t', '1', 'f'), hasLength(1));
      expect(store.pendingCount, 1);
    });
  });

  test('the first of two deletes under one key stays, as in Go', () {
    RgaListState dead(HLC id, String nodeId) => RgaListState({
      'k': RgaNode(
        id: id,
        nodeId: nodeId,
        parentId: HLC.zero,
        value: const JsonValue(null),
        tombstone: true,
      ),
    });
    for (final name in ['a', 'deleter']) {
      final merged = mergeList(dead(h(1), name), dead(h(2, 'b'), 'b'));
      expect(merged.nodes['k']!.id, h(1));
      expect(merged.nodes['k']!.nodeId, 'a');
    }
  });

  test('an insert keeps its own node id', () {
    final own = applyChange(
      null,
      ChangeRecord(
        table: 't',
        pk: '1',
        field: 'f',
        crdtType: CrdtType.list,
        hlc: h(9),
        nodeId: 'a',
        listOp: ListOperation(
          ListOpType.insert,
          nodeId: h(3, 'b'),
          value: const JsonValue('x'),
        ),
      ),
    );
    expect(listNodeIds(own.listState!), [h(3, 'b')]);
  });

  test('a model value can be written over every stored list', () {
    for (final c in states) {
      final store = CrdtStore(
        'me',
        HybridClock('me'),
        persistDebounce: Duration.zero,
      );
      store.applyChanges([
        ChangeRecord(
          table: 't',
          pk: '1',
          field: 'f',
          crdtType: CrdtType.list,
          hlc: h(9),
          nodeId: 'a',
          state: FieldState(
            type: CrdtType.list,
            hlc: h(9),
            nodeId: 'a',
            listState: RgaListState.fromJson(c['state']),
          ),
        ),
      ]);
      final want = [...c['value']! as List<Object?>, 'new'];
      store.reconcileField('t', '1', 'f', CrdtType.list, want);
      expect(
        store.getDocument('t', '1')?['f'],
        contains('new'),
        reason: c['name']! as String,
      );
    }
  });

  test('a stored bad node does not stop later edits', () {
    final c = states.firstWhere((s) => s['name'] == 'delete without a node_id');
    final stored = FieldState(
      type: CrdtType.list,
      hlc: h(9),
      nodeId: 'a',
      listState: RgaListState.fromJson(c['state']),
    );
    final next = applyChange(stored, insert(20, 'c', after: h(2)));
    expect(
      jsonEquivalent([...c['value']! as List<Object?>, 'c'], next.value?.value),
      isTrue,
    );
  });
}
