/**
 * A stored text can hold a null fragment, or one longer than its content. The
 * Go tests write crdt/testdata/text_malformed_golden.json; regenerate it with
 * `UPDATE_GOLDEN=1 go test ./crdt/ -run TestTextMalformed_GoldenFixture`.
 */
import { describe, it, expect } from "vitest";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import {
  applyTextOp, applyTextOpTo, mergeText, newTextState, textDelta, textInsert, textInsertSpan, textLength, textOriginKey, textValue, usableText,
} from "../text.js";
import { compactTextState } from "../compact.js";
import { CRDTStore } from "../store.js";
import { HybridClock } from "../hlc.js";
import type { ChangeRecord, HLC, TextDeltaSegment, TextFragment, TextOperation, TextState } from "../types.js";

const golden: {
  name: string; state: TextState; value: string; length: number; delta: TextDeltaSegment[];
  scripts: {
    from_merge: boolean; delta: TextDeltaSegment[];
    edits: { op: TextOperation; hlc: HLC; value: string; length: number }[];
  }[]; compacted: string; merged: string;
}[] = JSON.parse(readFileSync(
  fileURLToPath(new URL("../../../crdt/testdata/text_malformed_golden.json", import.meta.url)), "utf8"));

const h = (ts: number, node = "a"): HLC => ({ ts: String(ts), c: 0, node });
const carrier = (ts: number, text_state: TextState): ChangeRecord => ({
  table: "t", pk: "1", field: "f", crdt_type: "text", hlc: h(ts), node_id: "a",
  state: { type: "text", hlc: h(ts), node_id: "a", text_state },
});

/** JSON with the keys of every object in order. */
const sorted = (v: unknown): string => JSON.stringify(v, (_, x) =>
  x && typeof x === "object" && !Array.isArray(x) ? Object.fromEntries(Object.entries(x).sort(([a], [b]) => (a < b ? -1 : 1))) : x);

describe("stored texts that are malformed", () => {
  it("has fixtures", () => expect(golden.length).toBeGreaterThan(50));

  it.each(golden)("reads as Go reads it: $name", ({ state: stored, value, length, delta, compacted }) => {
    const state = usableText(stored);
    const before = structuredClone(state);
    expect(textValue(state)).toBe(value);
    expect(textLength(state)).toBe(length);
    expect(textDelta(state)).toEqual(delta);
    expect(textValue(compactTextState(state, h(100, "z")).state)).toBe(compacted);
    expect(textValue(mergeText(newTextState(), state))).toBe(value);
    expect(state, "reading changes nothing").toEqual(before);
  });

  it.each(golden.map((c, i) => ({ ...c, previous: golden[Math.max(i - 1, 0)].state })))(
    "merges as Go merges it: $name", ({ state, previous, merged }) => {
      expect(textValue(mergeText(usableText(state), usableText(previous)))).toBe(merged);
    });

  it.each(golden)("takes edits as Go takes them: $name", ({ state: stored, scripts }) => {
    const state = usableText(stored);
    const starts = scripts.flatMap(({ from_merge, ...script }) =>
      (from_merge ? [mergeText(newTextState(), state), mergeText(state, newTextState())] : [state])
        .map((start) => ({ ...script, start })));
    for (const { start, edits, delta } of starts) {
      let copied = start;
      const edited = structuredClone(copied);
      for (const { op, hlc, value, length } of edits) {
        copied = applyTextOpTo(copied, op, hlc.node, hlc);
        expect([textValue(copied), textLength(copied)]).toEqual([value, length]);
        applyTextOp(edited, op, hlc.node, hlc);
        expect(textValue(edited)).toBe(value);
      }
      // As text: toEqual does not look at a key called __proto__.
      expect(sorted(textDelta(copied))).toBe(sorted(delta));
    }
  });

  it.each([
    ["null after a fragment", "abc+", h(1)],
    ["only a null fragment", "+", h(30)],
    ["no frags map", "+", h(30)],
  ])("goes on typing after: %s", (name, want, origin) => {
    const edited = structuredClone(golden.find((c) => c.name === name)!.state);
    expect(textInsert(edited, { origin: h(1), offset: 2 }, "+", "a", h(30)).origin).toEqual(origin);
    expect(textValue(edited)).toBe(want);
  });

  it.each(golden)("a store merges, edits, undoes and compacts it: $name", ({ state }) => {
    const store = new CRDTStore("me", new HybridClock("me"));
    store.applyChanges([carrier(9, structuredClone(state))]);
    store.applyChanges([carrier(10, structuredClone(state))]);
    const shown = () => store.getText("t", "1", "f");
    expect(shown()).toBe(textValue(mergeText(usableText(state), usableText(state))));

    store.insertText("t", "1", "f", 0, "new");
    expect(shown()).toContain("new");
    store.deleteText("t", "1", "f", 0, 1);
    expect(store.undo()).toBe(true);
    expect(store.undo()).toBe(true);
    store.compact(h(1, "z"));
    expect(store.getTextDelta("t", "1", "f").map((d) => d.insert).join("")).toBe(shown());
  });

  // These names are on every JavaScript object. A peer that used one as an
  // attribute stopped the client's sync for good.
  it.each(["constructor", "toString", "__proto__"])("takes an attribute called %s", (name) => {
    const attrs = (value: unknown) => JSON.parse(`{"${name}":${JSON.stringify(value)}}`);
    const state = (at: number): TextState => ({ frags: { [textOriginKey(h(1))]: [
      { origin: h(1), start: 0, content: "hi", length: 2, attrs: attrs({ value: at, hlc: h(at), node_id: "a" }) },
    ] } });
    const store = new CRDTStore("me", new HybridClock("me"));
    const shown = () => JSON.stringify(store.getTextDelta("t", "1", "f"));
    const looks = (value: unknown) => `[{"insert":"hi","attributes":{"${name}":${value}}}]`;
    const plain = state(1);
    delete plain.frags[textOriginKey(h(1))][0].attrs;
    store.applyChanges([carrier(2, plain)]);
    expect(shown()).toBe('[{"insert":"hi"}]');

    store.applyChanges([carrier(3, state(3))]);
    expect(shown()).toBe(looks(3));
    store.applyChanges([carrier(4, state(2))]);
    expect(shown(), "an older value does not win").toBe(looks(3));
    store.applyChanges([{ ...carrier(5, plain), state: undefined, text_op: {
      op: "format", spans: [{ origin: h(1), start: 0, length: 2 }], attrs: attrs(5) } }]);
    expect(shown()).toBe(looks(5));

    store.formatText("t", "1", "f", 0, 2, attrs(6));
    expect(shown()).toBe(looks(6));
    store.undo();
    expect(shown()).toBe(looks(5));
    store.formatText("t", "1", "f", 0, 1, { bold: true });
    expect(store.getTextDelta("t", "1", "f")).toHaveLength(2);
    store.undo();
    store.formatText("t", "1", "f", 0, 1, attrs({}));
    expect(store.getTextDelta("t", "1", "f")).toHaveLength(2);
    store.deleteText("t", "1", "f", 0, 1);
    store.undo();
    expect(shown()).toContain(`{"${name}":{}}`);
  });

  it("keeps two runs apart when only one has a __proto__ attribute", () => {
    const at = (attrs: string, start: number): TextFragment =>
      ({ origin: h(1), start, content: "ab", length: 2, attrs: JSON.parse(attrs) });
    const attr = (value: string) => `{"value":${value},"hlc":{"ts":"1","c":0,"node":"a"},"node_id":"a"}`;
    const state = { frags: { [textOriginKey(h(1))]: [
      at(`{"__proto__":${attr("{}")}}`, 0), at(`{"bold":${attr("true")}}`, 2),
    ] } };
    expect(JSON.stringify(textDelta(state))).toBe(
      '[{"insert":"ab","attributes":{"__proto__":{}}},{"insert":"ab","attributes":{"bold":true}}]');
  });

  it("undoes a format whose name nothing had set", () => {
    const store = new CRDTStore("me", new HybridClock("me"));
    store.insertText("t", "1", "f", 0, "hi");
    store.formatText("t", "1", "f", 0, 2, { constructor: 1 });
    store.undo();
    const undone = store.getPendingChanges().pop()!;
    expect(JSON.stringify(undone.text_op!.attrs)).toBe('{"constructor":null}');
    expect(store.getTextDelta("t", "1", "f")).toEqual([{ insert: "hi" }]);
  });

  it("takes an insert with no ref, and ignores one with no content", () => {
    const state = applyTextOpTo(newTextState(), { op: "insert", content: "ab" }, "a", h(1));
    expect(textValue(state)).toBe("ab");
    expect(applyTextOpTo(state, { op: "insert", content: "" }, "a", h(2))).toEqual(state);
  });

  it("undoes an insert with no clock", () => {
    const op: TextOperation = { op: "insert", content: "ab" };
    const zero = { ts: "0", c: 0, node: "" };
    const state = applyTextOpTo(newTextState(), op, "", zero);
    expect(textInsertSpan(op, zero)).toEqual({ origin: zero, start: 1, length: 2 });
    expect(Object.values(state.frags)[0][0].start).toBe(1);
  });

  // Two people typing in turn make a chain, each insert after the one before.
  it("reads a long chain", () => {
    const n = 20000;
    const state = newTextState();
    let parent: TextFragment["parent"];
    for (let i = 0; i < n; i++) {
      const origin = h(i + 1, i % 2 ? "a" : "b");
      state.frags[textOriginKey(origin)] = [{ origin, start: 0, content: String(i % 10), length: 1, parent }];
      parent = { origin, offset: 0 };
    }
    expect(textValue(state)).toBe("0123456789".repeat(n / 10));
  });
});
