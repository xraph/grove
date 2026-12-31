import 'dart:convert';

import 'package:grove_crdt/grove_crdt.dart';
import 'package:grove_crdt/src/types.dart' show wireChanges;
import 'package:test/test.dart';

/// Values nested too deep, as servers up to v1.10.6 store and send them. The
/// same states as in `crdt/depth_test.go`.
const _limit = 500;

Object? _nested(int levels) {
  Object? v = <Object?>[];
  for (var i = 1; i < levels; i++) {
    v = i.isOdd ? [v] : {'a': v};
  }
  return v;
}

Map<String, Object?> _h(int ts, [String node = 'a']) => {
  'ts': '$ts',
  'c': 0,
  'node': node,
};
String _key(int ts) => 'HLC{ts:$ts c:0 node:a}';
Map<String, Object?> _field(String type, Map<String, Object?> body) => {
  'type': type,
  'hlc': _h(5),
  'node_id': 'a',
  ...body,
};
Map<String, Object?> _node(int ts, Object? value) => {
  'id': _h(ts),
  'node_id': 'a',
  'parent_id': ts == 1 ? _h(0, '') : _h(ts - 1),
  'value': value,
};
Map<String, Object?> _counter(Object? value) => {
  'value': value,
  'counter_state': {
    'inc': {'a': 2},
    'dec': <String, Object?>{},
  },
};
Map<String, Object?> _doc(Map<String, Object?> fields) => {
  'doc_state': {'fields': fields},
};
Map<String, Object?> _text(Object? value) => {
  'text_state': {
    'frags': {
      _key(1): [
        {
          'origin': _h(1),
          'start': 0,
          'content': 'abc',
          'length': 3,
          'parent': {'origin': _h(0, ''), 'offset': 0},
          'attrs': {
            'b': {'value': value, 'hlc': _h(1), 'node_id': 'a'},
            'i': {'value': true, 'hlc': _h(1), 'node_id': 'a'},
          },
        },
      ],
    },
  },
};

final _states =
    <(String, String, Map<String, Object?> Function(Object?), Object?)>[
      ('register', 'lww', (v) => {'value': v}, null),
      (
        'list item',
        'list',
        (v) => {
          'list_state': {
            'nodes': {_key(1): _node(1, v), _key(2): _node(2, 'y')},
          },
        },
        [null, 'y'],
      ),
      (
        'set element',
        'set',
        (v) => {
          'set_state': {
            'entries': {
              for (final e in [v, 'b'])
                jsonEncode(e): [
                  {'node': 'a', 'hlc': _h(1)},
                ],
            },
            'removed': <String, Object?>{},
          },
        },
        ['b'],
      ),
      (
        'document field',
        'document',
        (v) => _doc({
          'p': _field('lww', {'value': v}),
        }),
        {'p': null},
      ),
      ('copy of a value', 'counter', _counter, 2),
      (
        'copy in a document',
        'document',
        (v) => _doc({'p': _field('counter', _counter(v))}),
        {'p': 2},
      ),
      (
        'copy next to a document in a document',
        'document',
        (v) => _doc({
          'p': _field('document', {
            'value': v,
            ..._doc({
              'p': _field('lww', {'value': 1}),
            }),
          }),
        }),
        {
          'p': {'p': 1},
        },
      ),
      ('text attribute', 'text', _text, 'abc'),
    ];

CrdtStore _pull(Map<String, Object?> change) =>
    CrdtStore('me', HybridClock('me', nowMs: () => 1000))..applyChanges(
      wireChanges([
        {
          'table': 't',
          'pk': '1',
          'field': 'f',
          'hlc': _h(5),
          'node_id': 'a',
          ...change,
        },
      ]),
    );

Object? _shown(CrdtStore s) =>
    jsonDecode(jsonEncode(s.getDocument('t', '1')!['f']));

void main() {
  for (final (name, type, body, left) in _states) {
    for (final levels in [_limit + 1, 3000]) {
      test('a $name nested $levels levels deep is left out', () {
        final store = _pull({
          'crdt_type': type,
          'state': _field(type, body(_nested(levels))),
        });
        expect(_shown(store), left);
        expect(jsonEncode(store.exportState()).length, lessThan(1500));
      });
    }

    test('a $name at the limit is kept', () {
      final wire = _field(type, body(_nested(_limit)));
      final kept = jsonEncode(FieldState.fromJson(wire).toJson());
      expect(kept, contains('[' * 2));
      expect(kept.length, greaterThan(1500));
    });
  }

  test('a register sent as a value is null when nested too deep', () {
    Object? shown(int levels) =>
        _shown(_pull({'crdt_type': 'lww', 'value': _nested(levels)}));
    expect(shown(_limit + 1), isNull);
    final second = _pull({
      'crdt_type': 'lww',
      'value': [1, _nested(_limit)],
    });
    expect(_shown(second), isNull, reason: 'not only the first item counts');
    final state = FieldState.fromJson(
      _field('lww', {'value': _nested(_limit + 1)}),
    );
    expect(state.value, const JsonValue(null), reason: 'as Go sends it');
    expect(jsonEncode(shown(_limit)), jsonEncode(_nested(_limit)));
  });

  test('a document leaves out a path with too many parts', () {
    String path(int parts) => List.filled(parts, 'p').join('.');
    final state = DocumentCrdtState.fromJson({
      'fields': {
        for (final parts in [100, 101, 9000])
          path(parts): _field('lww', {'value': parts}),
      },
    });
    expect(state.fields.keys, [path(100)]);
  });
}
