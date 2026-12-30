import 'dart:convert';

import 'package:grove_crdt/grove_crdt.dart';
import 'package:test/test.dart';

import 'support/fixture.dart';
import 'support/json_equivalent.dart';

typedef Json = Map<String, Object?>;

HLC h(int ts, [String node = 'a']) => HLC(BigInt.from(ts), 0, node);

FieldState fold(Iterable<ChangeRecord> changes) {
  FieldState? fs;
  for (final c in changes) {
    fs = applyChange(fs, c);
  }
  return fs!;
}

FieldState stored(FieldState fs) =>
    FieldState.fromJson(jsonDecode(encodeWire(fs.toJson())));

ChangeRecord path(HLC at, String path, {Object? value, bool delete = false}) =>
    ChangeRecord(
      table: 't',
      pk: '1',
      field: 'f',
      crdtType: CrdtType.document,
      hlc: at,
      nodeId: at.node,
      tombstone: delete,
      value: JsonValue({'path': path, if (!delete) 'value': value}),
    );

ChangeRecord listChange(HLC at, ListOperation op) => ChangeRecord(
  table: 't',
  pk: '1',
  field: 'f',
  crdtType: CrdtType.list,
  hlc: at,
  nodeId: at.node,
  listOp: op,
);

CrdtStore newStore() => CrdtStore(
  'me',
  HybridClock('me', nowMs: () => 1000),
  persistDebounce: Duration.zero,
);

void main() {
  // Written by the Go tests (TestDeliveryOrder_GoldenFixture).
  final cases = (jsonDecode(
    readFixture('../crdt/testdata/delivery_order_golden.json'),
  ) as List<Object?>).cast<Json>();

  group('every arrival order reaches the Go result', () {
    test('has fixtures', () => expect(cases.length, greaterThan(30)));

    for (final c in cases) {
      test(c['name']! as String, () {
        void check(FieldState fs, String reason) {
          final got = jsonDecode(encodeWire(fs.toJson())) as Json;
          expect(
            jsonEquivalent(c['value'] ?? <Object?>[], got['value']),
            isTrue,
            reason: '$reason: ${jsonEncode(got['value'])}',
          );
          if (c['state'] != null) {
            expect(
              jsonEquivalent(c['state'], got['list_state'] ?? got['doc_state']),
              isTrue,
              reason: '$reason: ${jsonEncode(got)}',
            );
          }
        }

        final changes = [
          for (final j in c['changes']! as List<Object?>)
            ChangeRecord.fromJson(j),
        ];
        check(fold(changes), 'in order');
        for (final order
            in (c['orders']! as List<Object?>).cast<List<Object?>>()) {
          final arrived = [for (final i in order) changes[i! as int]];
          check(fold(arrived), '$order');
          // Two devices fold a part each, store it, and merge their states.
          final cut = arrived.length ~/ 2;
          final left = stored(fold(arrived.take(cut)));
          final right = stored(fold(arrived.skip(cut)));
          check(mergeField(left, right), '$order, states');
          check(mergeField(right, left), '$order, states reversed');
        }
      });
    }
  });

  test('a list change that adds nothing keeps the node', () {
    final once = fold([
      listChange(
        h(1),
        ListOperation(
          ListOpType.insert,
          nodeId: h(1),
          value: const JsonValue('x'),
        ),
      ),
      listChange(h(3), ListOperation(ListOpType.delete, nodeId: h(1))),
      listChange(h(3), ListOperation(ListOpType.delete, nodeId: h(2))),
    ]);
    final again = mergeField(once, stored(once));
    for (final e in once.listState!.nodes.entries) {
      expect(again.listState!.nodes[e.key], same(e.value));
    }
  });

  test('placeholders older versions stored settle on one creator', () {
    RgaListState state(String creator) => RgaListState({
      hlcString(h(2)): RgaNode(
        id: h(2),
        nodeId: creator,
        parentId: HLC.zero,
        tombstone: true,
      ),
    });
    for (final (l, r) in [('x', 'a'), ('a', 'x'), ('x', 'y')]) {
      expect(
        mergeList(state(l), state(r)).nodes.values.single.nodeId,
        'a',
        reason: '$l, $r',
      );
    }
  });

  test('a whole-document replacement covers older path deletes', () {
    final whole = DocumentCrdtState({
      'a': FieldState(
        type: CrdtType.lww,
        hlc: h(6),
        nodeId: 'a',
        value: const JsonValue(1),
      ),
    }, h(6));
    final deletes = DocumentCrdtState(const {}, null, {'a': h(5), 'b': h(7)});
    for (final (l, r) in [(whole, deletes), (deletes, whole)]) {
      final merged = mergeDocument(l, r);
      expect(merged.fields.keys, ['a']);
      expect(merged.deleted, {'b': h(7)});
    }
  });

  test('the store keeps a path deleted when an older edit arrives', () {
    final s = newStore();
    s.setDocumentField('t', '1', 'f', 'addr.city', 'Oslo');
    s.deleteDocumentField('t', '1', 'f', 'addr');
    s.applyChanges([path(h(3, 'bob'), 'addr.zip', value: '0150')]);
    expect(s.getDocument('t', '1')!['f'], isEmpty);
  });

  test('restampPending moves a path delete to the fresh clock', () {
    final s = newStore();
    final c = s.deleteDocumentField('t', '1', 'f', 'addr')!;
    final fresh = s.restampPending(pendingKey(c))!;
    Map<String, HLC> deletes() =>
        s.getDocumentState('t', '1')!.fields['f']!.docState!.deleted;
    expect(deletes(), {'addr': fresh.hlc});

    final set = s.setDocumentField('t', '1', 'f', 'name', 'Ann')!;
    s.restampPending(pendingKey(set));
    expect(deletes(), {'addr': fresh.hlc});
  });

  test('a deleted null that is not at the head keeps its place', () {
    ListOperation ins(int id, HLC parent, Object? v) => ListOperation(
      ListOpType.insert,
      nodeId: h(id),
      parentId: parent,
      value: JsonValue(v),
    );
    FieldState? fs;
    for (final c in [
      listChange(h(1), ins(1, HLC.zero, 'a')),
      listChange(h(2), ins(2, h(1), null)),
      listChange(h(3), ins(3, h(2), 'c')),
      listChange(h(4), ListOperation(ListOpType.delete, nodeId: h(2))),
    ]) {
      fs = applyChange(fs, c);
    }
    // One device has only the delete; a state holding the deleted item arrives.
    final stub = applyChange(
      null,
      listChange(h(5), ListOperation(ListOpType.delete, nodeId: h(2))),
    );
    expect(listElements(mergeField(stub, fs!).listState!), ['a', 'c']);
  });

  test('compaction keeps the replacement marker', () {
    final s = DocumentCrdtState(const {}, h(3), {'a': h(5)});
    final r = compactDocumentState(s, h(9));
    expect(r.dropped, 1);
    expect(r.state.resetHlc, h(3));
  });
}
