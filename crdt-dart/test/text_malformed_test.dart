import 'dart:convert';

import 'package:grove_crdt/grove_crdt.dart';
import 'package:test/test.dart';

import 'support/fixture.dart';

typedef Json = Map<String, Object?>;

/// A stored text can hold a null fragment, or one longer than its content.
void main() {
  // Written by the Go tests (TestTextMalformed_GoldenFixture).
  final golden = (jsonDecode(
    readFixture('../crdt/testdata/text_malformed_golden.json'),
  ) as List<Object?>).cast<Json>();

  test('has fixtures', () => expect(golden.length, greaterThan(50)));

  for (final (i, c) in golden.indexed) {
    TextState load() => TextState.fromJson(c['state']);

    group('${c['name']}', () {
      test('reads as Go reads it', () {
        expect(textValue(load()), c['value']);
        expect(textLength(load()), c['length']);
        expect([for (final d in textDelta(load())) d.toJson()], c['delta']);
        expect(
          textValue(
            compactTextState(load(), HLC(BigInt.from(100), 0, 'z')).state,
          ),
          c['compacted'],
        );
        final previous = TextState.fromJson(
          golden[i == 0 ? 0 : i - 1]['state'],
        );
        expect(textValue(mergeText(load(), previous)), c['merged']);
      });

      test('takes edits as Go takes them', () {
        for (final script in (c['scripts']! as List<Object?>).cast<Json>()) {
          var s = load();
          if (script['from_merge']! as bool) s = mergeText(newTextState(), s);
          for (final edit in (script['edits']! as List<Object?>).cast<Json>()) {
            final at = HLC.fromJson(edit['hlc']);
            s = applyTextOpTo(
              s,
              TextOperation.fromJson(edit['op']),
              at.node,
              at,
            );
            expect(textValue(s), edit['value']);
            expect(textLength(s), edit['length']);
          }
          expect([for (final d in textDelta(s)) d.toJson()], script['delta']);
        }
      });
    });
  }

  test('keeps nothing that says nothing', () {
    final s = TextState.fromJson({
      'frags': {
        'x': [null],
        'y': null,
        'z': <Object?>[],
      },
    });
    expect(s.toJson(), {'frags': <String, Object?>{}});
  });
}
