/**
 * A list node that is its own ancestor used to send the list walk round
 * forever. The Go tests write crdt/testdata/list_cycle_golden.json; regenerate
 * it with `UPDATE_GOLDEN=1 go test ./crdt/ -run TestListCycle_GoldenFixture`.
 */
import { describe, it, expect } from "vitest";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { listElements, listNodeIds, mergeFieldState, mergeListState, usableState } from "../merge.js";
import { compactListState } from "../compact.js";
import { CRDTStore } from "../store.js";
import { HybridClock, HLC_ZERO } from "../hlc.js";
import { ValidationError } from "../errors.js";
import { MemoryStorage } from "../storage.js";
import type { ChangeRecord, FieldState, HLC, ListOperation, RGAListState } from "../types.js";

const golden: {
  states: { name: string; state: RGAListState; value: unknown[]; ids: HLC[] }[];
  refused: { change: ChangeRecord; error: string }[];
} = JSON.parse(readFileSync(
  fileURLToPath(new URL("../../../crdt/testdata/list_cycle_golden.json", import.meta.url)), "utf8"));

const h = (ts: number, node = "a"): HLC => ({ ts: String(ts), c: 0, node });
const change = (hlc: HLC, list_op?: ListOperation): ChangeRecord => ({
  table: "t", pk: "1", field: "f", crdt_type: "list", hlc, node_id: hlc.node, list_op,
});
const newStore = () => new CRDTStore("me", new HybridClock("me"));
const shown = (store: CRDTStore) => store.getDocument<{ f: unknown[] }>("t", "1")!.f;

describe("stored lists with a node that is its own ancestor", () => {
  it("has fixtures", () => expect(golden.states.length).toBeGreaterThan(40));

  it.each(golden.states)("reads as Go reads it: $name", ({ state: stored, value, ids }) => {
    const state = usableState({ type: "list", hlc: h(9), node_id: "a", list_state: stored }).list_state!;
    expect(listElements(state)).toEqual(value);
    expect(listNodeIds(state)).toEqual(ids);
    expect(listElements(mergeListState(state, structuredClone(state)))).toEqual(value);
    // Whatever order the nodes were stored in.
    const reversed = { nodes: Object.fromEntries(Object.entries(state.nodes ?? {}).reverse()) };
    expect(listElements(reversed)).toEqual(value);
    // Compaction ends too.
    expect(listElements(compactListState(state, h(100, "z")).state).length).toBeLessThanOrEqual(value.length);
  });

  it("loads into a store and takes later edits", () => {
    const { state, value } = golden.states.find((s) => s.name === "delete without a node_id")!;
    const store = newStore();
    store.applyChanges([{ ...change(h(9)), state: { type: "list", hlc: h(9), node_id: "a", list_state: state } }]);
    expect(shown(store)).toEqual(value);
    store.applyChanges([change(h(20), { op: "insert", node_id: h(20), parent_id: h(2), value: "c" })]);
    expect(shown(store)).toEqual([...value, "c"]);
  });

  const carrier = (ts: number, list_state: RGAListState): ChangeRecord =>
    ({ ...change(h(ts)), state: { type: "list", hlc: h(ts), node_id: "a", list_state } });

  it.each(golden.states)("a store merges, edits, undoes and compacts it: $name", ({ state, value }) => {
    const store = newStore();
    store.applyChanges([carrier(9, structuredClone(state))]);
    store.applyChanges([carrier(10, structuredClone(state))]);
    expect(shown(store)).toEqual(value);

    const { hlc } = store.insertIntoList("t", "1", "f", "new");
    expect(shown(store)).toContain("new");
    store.deleteFromList("t", "1", "f", hlc);
    expect(store.undo()).toBe(true);
    expect(shown(store)).toContain("new");
    store.deleteFromList("t", "1", "f", h(5));
    store.undo();
    store.compact(h(1, "z"));
    expect(shown(store)).toContain("new");
  });

  it("edits and undoes on a state without a nodes map", () => {
    const store = newStore();
    store.applyChanges([carrier(9, golden.states.find((s) => s.name === "no nodes map")!.state)]);
    store.deleteFromList("t", "1", "f", h(5));
    store.undo();
    expect(shown(store)).toEqual([]);
    store.insertIntoList("t", "1", "f", "new");
    expect(shown(store)).toEqual(["new"]);
  });

  it("ignores a zero-id node under the key of a real item", () => {
    const key = "HLC{ts:7 c:0 node:a}";
    const stored = carrier(9, { nodes: { [key]: { id: HLC_ZERO, node_id: "a", parent_id: HLC_ZERO, value: "zero" } } });
    const store = newStore();
    store.applyChanges([stored]);
    store.deleteFromList("t", "1", "f", h(7));
    store.undo();
    expect(shown(store), "there was no item to put back").toEqual([]);

    const other = newStore();
    other.applyChanges([stored, change(h(7), { op: "insert", value: "seven" })]);
    expect(shown(other)).toEqual(["seven"]);
  });

  it("keeps the first of two deletes under one key, as Go does", () => {
    const dead = (id: HLC, node_id: string) =>
      ({ nodes: { k: { id, node_id, parent_id: HLC_ZERO, value: null, tombstone: true } } });
    for (const name of ["a", "deleter"]) {
      const merged = mergeListState(dead(h(1), name), dead(h(2, "b"), "b")).nodes.k;
      expect([merged.id, merged.node_id]).toEqual([h(1), "a"]);
    }
  });

  it("loads one from storage", async () => {
    for (const { state, name } of golden.states) {
      const storage = new MemoryStorage();
      const list_state = structuredClone(state);
      storage.loadState = async () => new Map([["t", new Map([["1", {
        table: "t", pk: "1", tombstone: false,
        fields: { f: { type: "list" as const, hlc: h(9), node_id: "a", list_state } },
      }]])]]);
      const store = new CRDTStore("me", new HybridClock("me"), storage);
      await store.ready;
      expect(Array.isArray(shown(store)), name).toBe(true);
    }
  });
});

describe("list ops that Go refuses", () => {
  const local = mergeFieldState(null, change(h(1), { op: "insert", value: "kept" }));

  it("has fixtures", () => expect(golden.refused.length).toBe(9));

  it.each(golden.refused)("changes nothing: $error", ({ change: bad }) => {
    expect(mergeFieldState(local, bad)).toBe(local);
    expect(listElements(mergeFieldState(null, bad).list_state!)).toEqual([]);

    const store = newStore();
    store.applyChanges([bad]);
    expect(store.getDocument("t", "1"), "no record appears").toBeNull();
    expect(store.getCollection("t")).toEqual([]);
    store.applyChanges([change(h(1), { op: "insert", value: "kept" }), bad]);
    expect(shown(store)).toEqual(["kept"]);
  });

  it("treats a missing node_id like a zero one", () => {
    for (const op of ["delete", "move"] as const) {
      expect(mergeFieldState(local, change(h(5), { op, value: "x" }))).toBe(local);
    }
  });

  it("refuses the zero clock below a real parent too", () => {
    expect(mergeFieldState(local, change(HLC_ZERO, { op: "insert", parent_id: h(1), value: "x" }))).toBe(local);
  });

  it("leaves a field of another type alone", () => {
    const title: FieldState = { type: "lww", hlc: h(1), node_id: "a", value: "v" };
    expect(mergeFieldState(title, change(h(5), { op: "delete" }))).toBe(title);
  });

  it.each([["a zero", HLC_ZERO], ["no", undefined]])("the store refuses to delete %s node id", (_, id) => {
    const store = newStore();
    const { hlc } = store.insertIntoList("t", "1", "f", "kept");
    expect(() => store.deleteFromList("t", "1", "f", id as HLC)).toThrow(ValidationError);
    expect(shown(store)).toEqual(["kept"]);
    expect(store.pendingCount).toBe(1);
    store.deleteFromList("t", "1", "f", hlc);
    expect(shown(store)).toEqual([]);
  });

  it("still applies well-formed ops", () => {
    let fs = mergeFieldState(local, change(h(2), { op: "insert", node_id: HLC_ZERO, parent_id: h(1), value: "b" }));
    fs = mergeFieldState(fs, change(h(3), { op: "move", node_id: h(1), parent_id: h(2), value: "kept" }));
    expect(listElements(fs.list_state!)).toEqual(["b", "kept"]);
    const own = mergeFieldState(null, change(h(9), { op: "insert", node_id: h(3, "b"), value: "x" }));
    expect(listNodeIds(own.list_state!)).toEqual([h(3, "b")]);
    fs = mergeFieldState(fs, change(h(4), { op: "delete", node_id: h(2) }));
    expect(listElements(fs.list_state!)).toEqual(["kept"]);
  });
});
