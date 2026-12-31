/**
 * Values nested too deep, as servers up to v1.10.6 store and send them. The
 * same states as in crdt/depth_test.go.
 */
import { describe, it, expect } from "vitest";
import { HybridClock } from "../hlc.js";
import { usableState } from "../merge.js";
import { CRDTStore } from "../store.js";
import type { ChangeRecord, FieldState, HLC } from "../types.js";

const h = (ts: number, node = "a"): HLC => ({ ts: String(ts), c: 0, node });
const key = (ts: number): string => `HLC{ts:${ts} c:0 node:a}`;
const nested = (levels: number): unknown => {
  let v: unknown = [];
  for (let i = 1; i < levels; i++) v = i % 2 ? [v] : { a: v };
  return v;
};
/** What nested() makes, as JSON. JSON.stringify can run out of stack for it in Node 22. */
const nestedJSON = (v: unknown): string => {
  let open = "";
  let close = "";
  for (let next = v; next !== undefined; ) {
    const isList = Array.isArray(next);
    open += isList ? "[" : '{"a":';
    close = (isList ? "]" : "}") + close;
    next = isList ? (next as unknown[])[0] : (next as { a: unknown }).a;
  }
  return open + close;
};
const LIMIT = 500;
const lww = (value: unknown) => ({ type: "lww", hlc: h(1), node_id: "a", value });
const node = (ts: number, value: unknown) => ({ id: h(ts), node_id: "a", parent_id: h(ts - 1), value });
const list = (value: unknown) => ({ list_state: { nodes: { [key(1)]: { ...node(1, value), parent_id: h(0, "") }, [key(2)]: node(2, "y"), none: null } } });
const text = (value: unknown) => ({
  text_state: {
    frags: {
      [key(1)]: [null, { origin: h(1), start: 0, content: "abc", length: 3, parent: { origin: h(0, ""), offset: 0 }, attrs: { b: { value, hlc: h(1), node_id: "a" }, i: { value: true, hlc: h(1), node_id: "a" } } },
        { origin: h(1), start: 3, content: "d", length: 1, parent: { origin: h(0, ""), offset: 0 } }],
      none: null,
    },
  },
});
const counter = (value: unknown) => ({ value, counter_state: { inc: { a: 2 }, dec: {} } });

const states: [string, string, (deep: unknown) => object, unknown][] = [
  ["register", "lww", (value) => ({ value }), null],
  ["list item", "list", list, [null, "y"]],
  ["set element", "set", (v) => ({ set_state: { entries: { [nestedJSON(v)]: [{ node: "a", hlc: h(1) }], '"b"': [{ node: "a", hlc: h(1) }] }, removed: {} } }), ["b"]],
  ["document field", "document", (v) => ({ doc_state: { fields: { p: lww(v) } } }), { p: null }],
  ["copy of a value", "counter", counter, 2],
  ["copy in a document", "document", (v) => ({ doc_state: { fields: { p: { type: "counter", hlc: h(1), node_id: "a", ...counter(v) } } } }), { p: 2 }],
  ["copy next to a document in a document", "document", (value) => ({ doc_state: { fields: { p: { type: "document", hlc: h(1), node_id: "a", value, doc_state: { fields: { p: lww(1) } } } } } }), { p: { p: 1 } }],
  ["text attribute", "text", text, "abcd"],
];

const field = (type: string, body: object): FieldState => ({ type, hlc: h(5), node_id: "a", ...body }) as unknown as FieldState;
const pull = (change: Partial<ChangeRecord>): CRDTStore => {
  const store = new CRDTStore("me", new HybridClock("me"));
  store.applyChanges([{ table: "t", pk: "1", field: "f", hlc: h(5), node_id: "a", ...change } as ChangeRecord]);
  return store;
};

describe.each(states)("a %s", (_, type, body, left) => {
  it.each([LIMIT + 1, 5000])("that is nested %i levels deep is left out", (levels) => {
    const store = pull({ crdt_type: type as never, state: field(type, body(nested(levels))) });
    expect(store.getDocument("t", "1")!.f).toEqual(left);
    expect(JSON.stringify(store.exportState()).length).toBeLessThan(1000);
  });

  it("at the limit is kept as it is", () => {
    const fs = field(type, body(nested(LIMIT)));
    expect(usableState(fs)).toBe(fs);
  });
});

it("the test's own JSON is the same as JSON.stringify makes", () => {
  for (const levels of [1, 2, 3, LIMIT]) expect(nestedJSON(nested(levels))).toBe(JSON.stringify(nested(levels)));
});

it("a register sent as a value is null when it is nested too deep", () => {
  expect(pull({ crdt_type: "lww", value: nested(LIMIT + 1) }).getDocument("t", "1")!.f).toBeNull();
  expect(pull({ crdt_type: "lww", value: [1, nested(LIMIT)] }).getDocument("t", "1")!.f).toBeNull();
  expect(pull({ crdt_type: "lww", value: nested(LIMIT) }).getDocument("t", "1")!.f).toEqual(nested(LIMIT));
});

it("a text keeps its other attributes", () => {
  const store = pull({ crdt_type: "text", state: field("text", text(nested(LIMIT + 1))) });
  expect(store.getTextDelta("t", "1", "f")).toEqual([{ insert: "abc", attributes: { i: true } }, { insert: "d" }]);
});

it("every fragment of a text loses its deep attributes", () => {
  const frag = (start: number) => ({ origin: h(1), start, content: "x", length: 1, parent: { origin: h(0, ""), offset: 0 }, attrs: { b: { value: nested(LIMIT + 1), hlc: h(1), node_id: "a" } } });
  const store = pull({ crdt_type: "text", state: field("text", { text_state: { frags: { [key(1)]: [0, 1, 2, 3].map(frag) } } }) });
  expect(store.getTextDelta("t", "1", "f")).toEqual([{ insert: "xxxx" }]);
});

it("a document leaves out a path with too many parts", () => {
  const path = (parts: number): string => Array(parts).fill("p").join(".");
  const fields = { [path(100)]: lww(1), [path(101)]: lww(2), [path(9000)]: lww(3) };
  const store = pull({ crdt_type: "document", state: field("document", { doc_state: { fields } }) });
  expect(store.getDocument("t", "1")!.f).toEqual({ [path(100)]: 1 });
});
