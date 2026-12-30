/**
 * Edits arrive late, twice and in any order. Replays the histories in
 * crdt/testdata/delivery_order_golden.json, which the Go tests write, and
 * expects Go's result from every order. Regenerate them with
 * `UPDATE_GOLDEN=1 go test ./crdt/ -run TestDeliveryOrder_GoldenFixture`.
 */
import { describe, it, expect, vi } from "vitest";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import {
  documentResolve, listElements, mergeDocumentState, mergeFieldState, mergeFullFieldState,
  mergeListState, setElements,
} from "../merge.js";
import { compactDocument, compactDocumentState } from "../compact.js";
import { CRDTStore } from "../store.js";
import { HybridClock, hlcString } from "../hlc.js";
import type {
  ChangeRecord, DocumentCRDTState, DocumentState, FieldState, HLC, RGAListState,
  StorageAdapter,
} from "../types.js";

interface GoldenCase {
  name: string;
  changes: ChangeRecord[];
  orders: number[][];
  state: unknown;
  value: unknown;
}

const cases: GoldenCase[] = JSON.parse(readFileSync(
  fileURLToPath(new URL("../../../crdt/testdata/delivery_order_golden.json", import.meta.url)), "utf8"));

const h = (ts: number, node = "a"): HLC => ({ ts: String(ts), c: 0, node });
const fold = (changes: ChangeRecord[]): FieldState =>
  changes.reduce<FieldState | null>((fs, c) => mergeFieldState(fs, c), null)!;
const stored = <T>(v: T): T => JSON.parse(JSON.stringify(v));
/** As Go stores it: a clock's ts is a string. */
const wire = (v: unknown): unknown =>
  JSON.parse(JSON.stringify(v, (k, x) => (k === "ts" ? String(x) : x)));

const change = (rest: Partial<ChangeRecord> & Pick<ChangeRecord, "crdt_type" | "hlc">): ChangeRecord => ({
  table: "t", pk: "1", field: "f", node_id: rest.hlc.node, ...rest,
});
const setPath = (hlc: HLC, path: string, value: unknown) =>
  change({ crdt_type: "document", hlc, value: { path, value } });
const deletePath = (hlc: HLC, path: string) =>
  change({ crdt_type: "document", hlc, tombstone: true, value: { path } });

describe("every arrival order reaches Go's result", () => {
  const check = (c: GoldenCase, fs: FieldState): void => {
    if (fs.type === "set") return expect(setElements(fs.set_state!)).toEqual(c.value ?? []);
    if (fs.type === "list") expect(listElements(fs.list_state!)).toEqual(c.value ?? []);
    expect(wire(fs.list_state ?? fs.doc_state)).toEqual(c.state);
  };

  it("has fixtures", () => expect(cases.length).toBeGreaterThan(30));

  for (const c of cases) {
    it(c.name, () => {
      check(c, fold(c.changes));
      for (const order of c.orders) {
        const arrived = order.map((i) => c.changes[i]);
        check(c, fold(arrived));
        // Two devices fold a part each, store it, and merge their states.
        const cut = arrived.length >> 1;
        const left = stored(fold(arrived.slice(0, cut)));
        const right = stored(fold(arrived.slice(cut)));
        check(c, mergeFullFieldState(left, right));
        check(c, mergeFullFieldState(right, left));
      }
    });
  }
});

describe("lists", () => {
  const insert = (ts: number, value: string, parent?: HLC) =>
    change({ crdt_type: "list", hlc: h(ts), list_op: { op: "insert", node_id: h(ts), parent_id: parent, value } });
  const del = (ts: number, id: HLC) =>
    change({ crdt_type: "list", hlc: h(ts), list_op: { op: "delete", node_id: id } });

  it("keeps an item deleted when its insert arrives late or again", () => {
    expect(listElements(fold([del(2, h(1)), insert(1, "x")]).list_state!)).toEqual([]);
    expect(listElements(fold([insert(1, "x"), del(2, h(1)), insert(1, "x")]).list_state!)).toEqual([]);
  });

  it("uses the op's clock when an insert names no id, as Go does", () => {
    const zero = { ts: "0", c: 0, node: "" };
    for (const node_id of [undefined, zero]) {
      const fs = fold([change({ crdt_type: "list", hlc: h(1), list_op: { op: "insert", node_id, value: "x" } })]);
      expect(Object.keys(fs.list_state!.nodes)).toEqual([hlcString(h(1))]);
    }
  });

  it("keeps the same state when a change adds nothing", () => {
    const once = fold([insert(1, "x"), del(3, h(1)), del(3, h(2))]);
    const again = mergeFieldState(mergeFieldState(once, del(3, h(1))), del(3, h(2)));
    expect(again.list_state).toBe(once.list_state);
  });

  it("a deleted null that is not at the head keeps its place", () => {
    const history = [insert(1, "a"), change({ crdt_type: "list", hlc: h(2),
      list_op: { op: "insert", node_id: h(2), parent_id: h(1), value: null } }), insert(3, "c", h(2)), del(4, h(2))];
    // One device has only the delete; a state holding the deleted item arrives.
    const merged = mergeFullFieldState(fold([del(5, h(2))]), fold(history));
    expect(listElements(merged.list_state!)).toEqual(["a", "c"]);
  });

  it("repairs a placeholder an older version saved without a value", () => {
    const saved = { type: "list", hlc: h(4), node_id: "x", list_state: { nodes: { [hlcString(h(2))]: {
      id: h(2), node_id: "x", parent_id: { ts: 0, c: 0, node: "" }, tombstone: true,
    } } } } as unknown as FieldState;
    const arrived = [insert(1, "a"), insert(2, "b", h(1)), insert(3, "c", h(2))]
      .reduce(mergeFieldState, saved);
    expect(listElements(arrived.list_state!)).toEqual(["a", "c"]);
  });

  it("settles on one creator for placeholders older versions stored", () => {
    const state = (node_id: string): RGAListState => ({ nodes: { [hlcString(h(2))]: {
      id: h(2), node_id, parent_id: { ts: 0, c: 0, node: "" }, value: null, tombstone: true,
    } } });
    const want = mergeListState(state("x"), state("a"));
    expect(want.nodes[hlcString(h(2))].node_id).toBe("a");
    expect(mergeListState(state("a"), state("x"))).toEqual(want);
    expect(mergeListState(state("x"), state("y"))).toEqual(want);
  });
});

describe("document path deletes", () => {
  it("handles paths named like object members", () => {
    const fs = fold([
      deletePath(h(1), "a"),
      setPath(h(2), "constructor", 1),
      setPath(h(2), "toString.x", 2),
      setPath(h(2), ".lead", 3),
      setPath(h(1), "__proto__", 4),
      deletePath(h(3), "__proto__"),
    ]);
    expect(Object.keys(fs.doc_state!.deleted!).sort()).toEqual(["__proto__", "a"]);
    expect(Object.keys(fs.doc_state!.fields)).not.toContain("__proto__");
    // Clock zero is where an inherited member would pass for a delete.
    const zero = fold([deletePath(h(1), "a"), setPath(h(0), "constructor", 1), setPath(h(0), "toString.x", 2)]);
    expect(Object.keys(zero.doc_state!.fields)).toEqual(["constructor", "toString.x"]);
    const kept = fold([setPath(h(1), "__proto__", 4), setPath(h(2), "b", 1)]);
    expect(Object.keys(kept.doc_state!.fields).sort()).toEqual(["__proto__", "b"]);
    expect(documentResolve(fs.doc_state!)).toEqual({ constructor: 1, "toString.x": 2, ".lead": 3 });
  });

  it("drops deletes that a whole-document replacement covers", () => {
    const whole: DocumentCRDTState = {
      reset_hlc: h(6), fields: { a: { type: "lww", hlc: h(6), node_id: "a", value: 1 } },
    };
    const covered = mergeDocumentState(whole, { fields: {}, deleted: { a: h(5) } });
    expect(covered.fields).toHaveProperty("a");
    expect(covered).not.toHaveProperty("deleted");
    expect(mergeDocumentState({ fields: {}, deleted: { a: h(5), b: h(7) } }, whole).deleted).toEqual({ b: h(7) });
  });

  it("keeps the newest replacement and merges lists and documents at a path", () => {
    const node = (ts: number, value: string) => ({
      [hlcString(h(ts))]: { id: h(ts), node_id: "a", parent_id: { ts: "0", c: 0, node: "" }, value },
    });
    const state = (ts: number, value: string): DocumentCRDTState => ({
      reset_hlc: h(ts),
      fields: {
        items: { type: "list", hlc: h(ts + 2), node_id: "a", list_state: { nodes: node(ts, value) } },
        sub: { type: "document", hlc: h(ts + 2), node_id: "a", doc_state: {
          fields: { [value]: { type: "lww", hlc: h(ts), node_id: "a", value } },
        } },
      },
    });
    for (const merged of [
      mergeDocumentState(state(1, "x"), state(2, "y")), mergeDocumentState(state(2, "y"), state(1, "x")),
    ]) {
      expect(merged.reset_hlc).toEqual(h(2));
      expect(merged.fields.items.hlc).toEqual(h(4));
      expect(merged.fields.sub.hlc).toEqual(h(4));
      expect(documentResolve(merged)).toEqual({ items: ["y", "x"], sub: { x: "x", y: "y" } });
    }
  });

  it("merging with a missing state keeps the other", () => {
    const doc: DocumentCRDTState = { fields: {}, deleted: { a: h(1) } };
    const list: RGAListState = { nodes: {} };
    expect(mergeDocumentState(undefined, doc)).toBe(doc);
    expect(mergeDocumentState(doc, undefined)).toBe(doc);
    expect(mergeDocumentState(undefined, undefined)).toEqual({ fields: {} });
    expect(mergeListState(undefined, list)).toBe(list);
    expect(mergeListState(list, undefined)).toBe(list);
    expect(mergeListState(undefined, undefined)).toEqual({ nodes: {} });
  });

  it("ignores a change that names no path", () => {
    const before = fold([setPath(h(1), "a", 1)]);
    const after = mergeFieldState(before, change({ crdt_type: "document", hlc: h(2), value: {} }));
    expect(after.doc_state).toEqual(before.doc_state);
    expect(after.hlc).toEqual(h(2));
  });

  it("deletes everything under the path in the local store, and keeps it deleted", () => {
    const store = new CRDTStore("me", new HybridClock("me"), undefined, { persistDebounceMs: 0 });
    store.setDocumentField("t", "1", "f", "addr.city", "Oslo");
    store.setDocumentField("t", "1", "f", "name", "Ann");
    store.deleteDocumentField("t", "1", "f", "addr");
    expect(store.getDocument("t", "1")).toMatchObject({ f: { name: "Ann" } });
    store.applyChanges([setPath(h(3, "bob"), "addr.zip", "0150")]);
    expect((store.getDocument("t", "1") as { f: unknown }).f).toEqual({ name: "Ann" });

    // A delete of something this device has not seen yet is kept too.
    store.deleteDocumentField("t", "2", "f", "addr");
    store.applyChanges([{ ...setPath(h(3, "bob"), "addr.zip", "0150"), pk: "2" }]);
    expect((store.getDocument("t", "2") as { f: unknown }).f).toEqual({});
  });

  it("a local write loses to a newer delete here as it does everywhere else", () => {
    // Ann's clock is 99 s ahead; Bob's follows a remote clock by at most 5 s.
    const at = (node: string, now: number) =>
      new CRDTStore(node, new HybridClock(node, { nowFn: () => now }), undefined, { persistDebounceMs: 0 });
    const ann = at("ann", 100_000);
    const bob = at("bob", 1_000);
    bob.applyChanges([ann.deleteDocumentField("t", "1", "f", "addr")]);
    ann.applyChanges([bob.setDocumentField("t", "1", "f", "addr.city", "Oslo")]);
    expect((ann.getDocument("t", "1") as { f: unknown }).f).toEqual({});
    expect((bob.getDocument("t", "1") as { f: unknown }).f).toEqual({});
  });

  describe("on a field of another type", () => {
    const value = change({ crdt_type: "lww", hlc: h(1), value: { x: 1, y: 2 } });
    const count = change({ crdt_type: "counter", hlc: h(1), counter_delta: { inc: 5, dec: 0 } });

    it("change nothing, whichever arrives first", () => {
      for (const other of [value, count]) {
        const want = fold([other]);
        expect(fold([other, deletePath(h(2), "x")])).toEqual(want);
        expect(fold([deletePath(h(2), "x"), other])).toEqual(want);
        const deleted = fold([deletePath(h(2), "x")]);
        expect(mergeFullFieldState(deleted, want)).toEqual(want);
        // A full state from elsewhere proves that the field is a document.
        expect(mergeFullFieldState(want, deleted).doc_state).toEqual(deleted.doc_state);
      }
    });

    it("a deleting change of any other type still merges by clock", () => {
      const newer = change({ crdt_type: "lww", hlc: h(2), value: null, tombstone: true });
      expect(mergeFieldState(fold([count]), newer)).toMatchObject({ type: "lww", hlc: h(2) });
    });

    it("a document the server emptied replaces a value it refused", () => {
      const store = new CRDTStore("me", new HybridClock("me", { nowFn: () => 5 }), undefined, { persistDebounceMs: 0 });
      const history = [setPath(h(1, "bob"), "a", 1), deletePath(h(9, "bob"), "a")];
      store.applyChanges([history[0]]);
      store.setField("t", "1", "f", "mine");
      const state = fold(history);
      store.applyChanges([change({ crdt_type: "document", hlc: state.hlc, state })]);
      expect(store.getDocument("t", "1")).toMatchObject({ f: {} });
    });

    it("a path write still turns the field into a document", () => {
      const store = new CRDTStore("me", new HybridClock("me"), undefined, { persistDebounceMs: 0 });
      store.setField("t", "1", "f", 5);
      store.setDocumentField("t", "1", "f", "a", 1);
      expect(store.getDocument("t", "1")).toMatchObject({ f: { a: 1 } });
    });

    it("leave the newer clock to win once the document holds a value or was replaced", () => {
      const written = fold([setPath(h(2), "x", 1)]);
      expect(mergeFullFieldState(written, fold([value])).type).toBe("document");
      const emptied: FieldState = { type: "document", hlc: h(2), node_id: "a", doc_state: { fields: {}, reset_hlc: h(2) } };
      expect(mergeFullFieldState(emptied, fold([value])).type).toBe("document");
      const bare: FieldState = { type: "document", hlc: h(2), node_id: "a" };
      expect(mergeFullFieldState(bare, fold([value]))).toEqual(fold([value]));
    });

    it("change nothing in the store", () => {
      const store = new CRDTStore("me", new HybridClock("me"), undefined, { persistDebounceMs: 0 });
      store.setField("t", "1", "f", { x: 1, y: 2 });
      store.deleteDocumentField("t", "1", "f", "x");
      expect(store.getDocument("t", "1")).toMatchObject({ f: { x: 1, y: 2 } });
    });

  });

  describe("made before the stored state has loaded", () => {
    /** The record's fields after loading, and as last saved. */
    async function load(fields: DocumentState["fields"], early: (s: CRDTStore) => void) {
      const doc: DocumentState = { table: "t", pk: "1", tombstone: false, fields };
      const saved: DocumentState[] = [];
      const storage: StorageAdapter = {
        loadState: async () => new Map([["t", new Map([["1", stored(doc)]])]]),
        saveDocument: async (_table, _pk, d) => { saved.push(stored(d)); },
        deleteDocument: async () => {},
        loadPendingChanges: async () => [],
        savePendingChanges: async () => {},
      };
      const store = new CRDTStore("me", new HybridClock("me"), storage, { persistDebounceMs: 0 });
      early(store);
      await store.ready;
      await vi.waitFor(() => expect(saved.length).toBeGreaterThan(0));
      const loaded = store.exportTable("t")["1"].fields;
      expect(wire(saved[saved.length - 1].fields)).toEqual(wire(loaded));
      return loaded;
    }
    const deleteA = (s: CRDTStore) => { s.deleteDocumentField("t", "1", "f", "a"); };

    it("leave a field of another type alone", async () => {
      const f = fold([change({ crdt_type: "lww", hlc: h(1), value: { a: 1, b: 2 } })]);
      expect(await load({ f }, deleteA)).toEqual({ f });
    });

    it("are kept on a stored document", async () => {
      const { f } = await load({ f: fold([setPath(h(1), "a", 1), setPath(h(1), "b", 2)]) }, deleteA);
      expect(Object.keys(f.doc_state!.fields)).toEqual(["b"]);
      expect(Object.keys(f.doc_state!.deleted!)).toEqual(["a"]);
    });

    it("are kept when the stored record lacks the field", async () => {
      const other = fold([change({ crdt_type: "lww", hlc: h(1), value: 1 })]);
      const loaded = await load({ other }, deleteA);
      expect(loaded.other).toEqual(other);
      expect(Object.keys(loaded.f.doc_state!.deleted!)).toEqual(["a"]);
    });

    it("do not stop a newer write from replacing a field of another type", async () => {
      const f = fold([change({ crdt_type: "lww", hlc: h(1), value: 5 })]);
      const loaded = await load({ f }, (s) => { s.setDocumentField("t", "1", "f", "a", 1); });
      expect(documentResolve(loaded.f.doc_state!)).toEqual({ a: 1 });
    });
  });

  it("undoing a delete brings the values back", () => {
    const store = new CRDTStore("me", new HybridClock("me"), undefined, { persistDebounceMs: 0 });
    store.setDocumentField("t", "1", "f", "addr", "x");
    store.setDocumentField("t", "1", "f", "addr.city", "Oslo");
    store.deleteDocumentField("t", "1", "f", "addr");
    store.undo();
    expect(store.getDocument("t", "1")).toMatchObject({ f: { addr: "x", "addr.city": "Oslo" } });
  });

  it("compaction drops the records older than the horizon", () => {
    const state: DocumentCRDTState = { fields: {}, deleted: { x: h(5), y: h(10), z: h(15) } };
    expect(compactDocumentState(state, h(10))).toEqual({
      state: { fields: {}, deleted: { y: h(10), z: h(15) } }, dropped: 1,
    });
    expect(compactDocumentState(state, h(20))).toEqual({ state: { fields: {} }, dropped: 3 });
    expect(compactDocumentState({ fields: {} }, h(20)).dropped).toBe(0);
    const kept = compactDocumentState(state, h(1));
    expect(kept.state).toBe(state);

    const doc = (doc_state: DocumentCRDTState): DocumentState => ({
      table: "t", pk: "1", tombstone: false,
      fields: { f: { type: "document", hlc: h(15), node_id: "a", doc_state } },
    });
    expect(compactDocument(doc(state), h(10))).toEqual({
      doc: doc({ fields: {}, deleted: { y: h(10), z: h(15) } }), dropped: 1,
    });
    const plain: DocumentState = { table: "t", pk: "1", fields: {}, tombstone: false };
    expect(compactDocument(plain, h(10)).doc).toBe(plain);
    const same = doc(state);
    expect(compactDocument(same, h(1)).doc).toBe(same);
  });
});
