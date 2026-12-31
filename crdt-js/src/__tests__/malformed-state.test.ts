/**
 * States with parts missing, null or under a key that is not theirs, as servers
 * up to v1.10.6 store and send them. Replays
 * crdt/testdata/malformed_state_golden.json, which the Go tests write.
 * Regenerate it with
 * `UPDATE_GOLDEN=1 go test ./crdt/ -run TestMalformedState_GoldenFixture`.
 */
import { describe, it, expect } from "vitest";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { HybridClock } from "../hlc.js";
import { usableState } from "../merge.js";
import { CRDTStore } from "../store.js";
import { SyncEngine } from "../sync.js";
import type { CRDTClient } from "../client.js";
import type { ChangeRecord, DocumentState, FieldState, HLC, StorageAdapter } from "../types.js";

const cases: { name: string; change: ChangeRecord; value: unknown; stored: FieldState }[] = JSON.parse(readFileSync(
  fileURLToPath(new URL("../../../crdt/testdata/malformed_state_golden.json", import.meta.url)), "utf8"));

const h = (ts: number, node = "a"): HLC => ({ ts: String(ts), c: 0, node });
const copy = <T>(v: T): T => JSON.parse(JSON.stringify(v));
const newStore = (storage?: StorageAdapter): CRDTStore =>
  new CRDTStore("me", new HybridClock("me"), storage, { persistDebounceMs: 0 });
const record = (state: FieldState): DocumentState => ({ table: "t", pk: "1", tombstone: false, fields: { f: state } });

describe.each(cases.map((c): [string, typeof c] => [c.name, c]))("a damaged state: %s", (name, c) => {
  // Go writes a missing type as an empty one. Both read the same.
  const stored: FieldState = name.endsWith("does not say its type")
    ? JSON.parse(JSON.stringify(c.stored).replace('"type":"",', "")) : c.stored;
  const check = (store: CRDTStore, merged = false): void => {
    expect(store.getDocument("t", "1")).toEqual({ _table: "t", _pk: "1", f: c.value });
    // Merging gives a nested field without a state an empty one, as in Go.
    if (!(merged && name.endsWith("without a state"))) expect(store.exportTable("t")["1"].fields.f).toEqual(stored);

    // It takes edits like any other, and clears up like any other.
    if (c.change.crdt_type === "set") {
      store.addToSet("t", "1", "f", ["z"]);
      expect(store.getDocument("t", "1")!.f).toEqual([...(c.value as string[]), "z"]);
      store.removeFromSet("t", "1", "f", ["z"]);
    } else if (c.change.crdt_type === "counter") {
      store.incrementCounter("t", "1", "f", 3);
      expect(store.getDocument("t", "1")!.f).toBe((c.value as number) + 3);
      store.decrementCounter("t", "1", "f", 3);
    } else if (c.change.crdt_type === "list") {
      for (const id of store.getListNodeIds("t", "1", "f")) store.deleteFromList("t", "1", "f", id);
      expect(store.getDocument("t", "1")!.f, "an edit finds every item").toEqual([]);
      return;
    } else if (c.change.crdt_type === "text") {
      store.deleteText("t", "1", "f", 0, (c.value as string).length);
      expect(store.getDocument("t", "1")!.f, "an edit finds every character").toBe("");
      return;
    } else {
      store.applyChanges([{ table: "t", pk: "1", field: "f", crdt_type: "document", hlc: h(9), node_id: "b", value: { path: "z", value: 1 } }]);
      expect(store.getDocument("t", "1")!.f).toEqual({ ...(c.value as object), z: 1 });
      store.applyChanges([{ table: "t", pk: "1", field: "f", crdt_type: "document", hlc: h(10), node_id: "b", tombstone: true, value: { path: "z" } }]);
    }
    store.compact(h(100));
    expect(store.getDocument("t", "1")!.f).toEqual(c.value);
  };

  it("pulls, once or twice, and does not stop the sync", async () => {
    const store = newStore();
    const since: unknown[] = [];
    const client = {
      pull: async (_tables: unknown, from?: HLC) => {
        since.push(from?.ts);
        return { changes: [copy(c.change), copy(c.change)], latest_hlc: h(9) };
      },
    } as unknown as CRDTClient;
    const engine = new SyncEngine(client, store);
    await engine.sync();
    await engine.sync();
    expect(since).toEqual([undefined, "9"]);
    check(store, true);
  });

  it("imports", () => {
    const store = newStore();
    store.importState({ ...store.exportState(), tables: { t: { "1": record(copy(c.change.state!)) } } });
    check(store);
  });

  it("loads from this device's storage", async () => {
    const store = newStore({
      loadState: async () => new Map([["t", new Map([["1", record(copy(c.change.state!))]])]]),
      saveDocument: async () => {}, deleteDocument: async () => {},
      loadPendingChanges: async () => [], savePendingChanges: async () => {},
    });
    await store.ready;
    check(store);
  });

  it("is repaired to what the server sends once it is upgraded", () => {
    expect(usableState(copy(c.change.state!))).toEqual(stored);
    const whole = copy(stored);
    expect(usableState(whole)).toBe(whole);
  });
});

describe("a state that needs no repair", () => {
  it.each([
    ["counter", { counter_state: { inc: { a: 1 }, dec: {} } }],
    ["set", { set_state: { entries: { '"x"': [{ node: "a", hlc: h(1) }] }, removed: {} } }],
    ["document", { doc_state: { fields: { p: { type: "lww", hlc: h(1), node_id: "a", value: null } }, deleted: { q: h(2) } } }],
    ["list", { list_state: { nodes: { "HLC{ts:1 c:0 node:a}": { id: h(1), node_id: "a", parent_id: h(0, ""), value: 1 }, bad: 1, none: null } } }],
    ["text", { text_state: { frags: { "HLC{ts:1 c:0 node:a}": [null, { origin: h(1), start: 0, content: "x", length: 1 }], bad: 1, odd: ["x"] } } }],
    ["lww", { value: null }],
  ])("is the very same %s", (type, rest) => {
    const fs = { type, hlc: h(1), node_id: "a", ...rest } as unknown as FieldState;
    expect(usableState(fs)).toBe(fs);
  });

  it("keeps the clocks of a document whose fields are repaired", () => {
    const doc_state = { fields: null, reset_hlc: h(3), deleted: { p: h(4) } } as never;
    expect(usableState({ type: "document", hlc: h(1), node_id: "a", doc_state }).doc_state)
      .toEqual({ fields: {}, reset_hlc: h(3), deleted: { p: h(4) } });
  });

  const node = (ts: number, value: string) => ({ id: h(ts), node_id: "a", parent_id: h(0, ""), value });
  const frag = (ts: number, start: number, content: string) =>
    ({ origin: h(ts), start, content, length: content.length, parent: { origin: h(0, ""), offset: 0 } });
  const repaired = (state: object) => usableState({ type: "list", hlc: h(9), node_id: "a", ...copy(state) } as unknown as FieldState);

  it("moves a list node to its key, whatever is there or next to it", () => {
    const own = "HLC{ts:1 c:0 node:a}";
    expect(repaired({ list_state: { nodes: { [own]: 1, bad: null, k: node(1, "x") } } }).list_state!.nodes)
      .toEqual({ [own]: node(1, "x"), bad: null });
  });

  it("moves text to its key, past nulls and what is no fragment", () => {
    const own = "HLC{ts:1 c:0 node:a}";
    expect(repaired({ text_state: { frags: { [own]: [null, frag(1, 0, "ab")], bad: 1, k: [frag(1, 2, "cd"), null] } } }).text_state!.frags)
      .toMatchObject({ [own]: [{ content: "ab" }, { content: "cd" }] });
  });

  it("does not change the state it repairs", () => {
    for (const { change } of cases) {
      const before = copy(change.state!);
      usableState(change.state!);
      expect(change.state).toEqual(before);
    }
  });
});
