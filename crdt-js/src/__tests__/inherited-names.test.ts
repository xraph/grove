/**
 * A peer picks the names in a change, and some of them ("constructor",
 * "__proto__") are members every object already has. They are names like any
 * other. Replays crdt/testdata/inherited_names_golden.json, which the Go tests
 * write. Regenerate it with
 * `UPDATE_GOLDEN=1 go test ./crdt/ -run TestInheritedNames_GoldenFixture`.
 */
import { describe, it, expect } from "vitest";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import {
  canonicalSetState, documentResolve, mergeCounter, mergeFullFieldState, mergeSet, setElements,
} from "../merge.js";
import { compactDocument, compactDocumentState, compactSetState } from "../compact.js";
import { ownEntry } from "../immutable.js";
import { CRDTStore } from "../store.js";
import type { StateSnapshot } from "../store.js";
import { SyncEngine } from "../sync.js";
import type { MergeHook, StorageHook, StorePlugin, WriteHook } from "../plugin.js";
import type { CRDTClient } from "../client.js";
import { HybridClock } from "../hlc.js";
import type {
  ChangeRecord, DocumentState, FieldState, HLC, ORSetState, ORSetTag, StorageAdapter,
} from "../types.js";

interface NameCase {
  name: string;
  changes: ChangeRecord[];
  states: Record<string, unknown>;
  values: Record<string, unknown>;
}

const cases: NameCase[] = JSON.parse(readFileSync(
  fileURLToPath(new URL("../../../crdt/testdata/inherited_names_golden.json", import.meta.url)), "utf8"));
const names = ["constructor", "__proto__", "toString", "hasOwnProperty"];

const h = (ts: number, node = "a"): HLC => ({ ts: String(ts), c: 0, node });
const stored = <T>(v: T): T => JSON.parse(JSON.stringify(v));
const rec = <T>(key: string, value: T): Record<string, T> => Object.fromEntries([[key, value]]);
const newStore = (nodeID = "me", storage?: StorageAdapter) =>
  new CRDTStore(nodeID, new HybridClock(nodeID), storage, { persistDebounceMs: 0 });
const change = (rest: Partial<ChangeRecord> & Pick<ChangeRecord, "crdt_type">): ChangeRecord =>
  ({ table: "t", pk: "1", field: "f", hlc: h(2), node_id: "a", ...rest });

/** JSON with sorted keys, so that no assertion looks a name up either. */
const text = (v: unknown): string => {
  if (Array.isArray(v)) return `[${v.map(text).join()}]`;
  if (v === null || typeof v !== "object") return JSON.stringify(v) ?? "undefined";
  const entries = Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1));
  return `{${entries.map(([k, x]) => `${JSON.stringify(k)}:${text(x)}`).join()}}`;
};
const subState = (fs: FieldState): unknown =>
  fs.counter_state ?? fs.set_state ?? fs.list_state ?? fs.doc_state ?? fs.text_state ?? fs.value;

describe("every name reaches Go's result", () => {
  it("has fixtures", () => expect(cases.length).toBeGreaterThan(50));

  for (const c of cases) {
    const { table, pk } = c.changes[0];
    const check = (store: CRDTStore): void => {
      const doc = Object.entries(store.getDocument(table, pk)!)
        .filter(([k]) => k !== "_table" && k !== "_pk");
      const fields = new Map(Object.entries(new Map(Object.entries(store.exportTable(table))).get(pk)!.fields));
      expect(text([...fields.keys()].sort())).toBe(text(Object.keys(c.states).sort()));
      for (const [field, state] of Object.entries(c.states)) {
        expect(text(subState(fields.get(field)!))).toBe(text(state));
      }
      // Go nests dotted paths; crdt-js documents stay flat.
      if (!c.name.startsWith("document_path_under")) {
        expect(text(Object.fromEntries(doc))).toBe(text(c.values));
      }
    };
    const replay = (changes: ChangeRecord[]): CRDTStore => {
      const store = newStore();
      store.applyChanges(stored(changes));
      return store;
    };

    it(c.name, () => {
      check(replay(c.changes));
      // A set add that arrives twice is stored twice here and once in Go, whatever
      // the names are, so the sets arrive once.
      const again = c.changes[0].crdt_type === "set" ? [] : c.changes;
      check(replay([...c.changes].reverse().concat(again)));

      const copy = newStore();
      copy.importState(stored(replay(c.changes).exportState()));
      check(copy);

      // Another device sends its whole state instead of its changes.
      const cut = c.changes.length >> 1;
      const there = replay(c.changes.slice(cut));
      const here = replay(c.changes.slice(0, cut));
      here.applyChanges(Object.entries(Object.entries(there.exportTable(table))[0][1].fields).map(([field, state]) =>
        change({ table, pk, field, crdt_type: state.type, hlc: state.hlc, node_id: state.node_id, state: stored(state) })));
      check(here);
    });
  }
});

describe.each(names)("a peer that uses the name %s", (name) => {
  it("does not stop the sync engine", async () => {
    const store = newStore();
    const since: unknown[] = [];
    const pushed: ChangeRecord[] = [];
    const client = {
      pull: async (_tables: unknown, from?: HLC) => {
        since.push(from?.ts);
        return { changes: [change({ field: name, crdt_type: "lww", value: 1 })], latest_hlc: h(9) };
      },
      push: async (changes: ChangeRecord[]) => {
        pushed.push(...changes);
        return { merged: changes.length, latest_hlc: h(9) };
      },
    } as unknown as CRDTClient;
    const engine = new SyncEngine(client, store);
    store.setField("t", "2", "mine", 1);

    await engine.sync();
    await engine.sync();
    expect(since).toEqual([undefined, "9"]);
    expect(pushed.map((c) => c.field)).toEqual(["mine"]);
    expect(store.pendingCount).toBe(0);
  });

  it("reports the change to merge plugins as new, then as a conflict", () => {
    const seen: unknown[] = [];
    const store = newStore();
    const plugin: StorePlugin & MergeHook = {
      name: "p",
      afterMerge: (ev) => { seen.push([ev.conflictDetected, ev.winnerNodeId]); },
    };
    store.use(plugin);
    store.applyChanges([1, 2].map((ts) => change({ field: name, crdt_type: "lww", hlc: h(ts), value: ts })));
    expect(seen).toEqual([[false, "a"], [true, "a"]]);
  });

  it("finds nothing in a field that was never written", () => {
    const store = newStore();
    store.setField("t", "1", "other", 1);
    expect(store.getText("t", "1", name)).toBe("");
    expect(store.getTextDelta("t", "1", name)).toEqual([]);
    expect(store.getTextRefAt("t", "1", name, 0)).toBeNull();
    expect(store.getTextIndexOf("t", "1", name, { origin: h(1), offset: 0 })).toBeNull();
    expect(store.getListNodeIds("t", "1", name)).toEqual([]);
  });

  it("can be a field this device writes and undoes", () => {
    const store = newStore();
    store.setField("t", "1", name, 1);
    store.setField("t", "1", name, 2);
    store.undo();
    expect(text(store.getDocument("t", "1"))).toBe(text({ _table: "t", _pk: "1", ...rec(name, 1) }));

    store.addToSet("t", "2", name, ["x", "y"]);
    store.removeFromSet("t", "2", name, ["x"]);
    expect(text(store.getDocument("t", "2"))).toBe(text({ _table: "t", _pk: "2", ...rec(name, ["y"]) }));

    store.insertText("t", "3", name, 0, "hi");
    store.insertText("t", "3", name, 2, "!");
    expect(store.getText("t", "3", name)).toBe("hi!");

    store.insertIntoList("t", "4", name, "x");
    expect(store.getListNodeIds("t", "4", name)).toHaveLength(1);
  });

  it("can be the id of the node that counts", () => {
    const store = newStore(name);
    store.incrementCounter("t", "1", "f", 3);
    store.incrementCounter("t", "1", "f", 4);
    store.decrementCounter("t", "1", "f", 1);
    expect(store.getDocument("t", "1")).toMatchObject({ f: 6 });
    store.undo();
    store.undo();
    expect(store.getDocument("t", "1")).toMatchObject({ f: 3 });
  });

  it("can be the id of a node that counts after another one", () => {
    const store = newStore(name);
    store.applyChanges([change({ crdt_type: "counter", counter_delta: { inc: 5, dec: 1 } })]);
    expect(store.incrementCounter("t", "1", "f", 3)!.counter_delta).toEqual({ inc: 3, dec: 0 });
    expect(store.decrementCounter("t", "1", "f", 2)!.counter_delta).toEqual({ inc: 3, dec: 2 });
    expect(store.getDocument("t", "1")).toMatchObject({ f: 5 });
  });

  it("gives plugins no earlier state and no result where there is none", () => {
    const seen: unknown[] = [];
    const plugin: StorePlugin & WriteHook & MergeHook = {
      name: "p",
      beforeWrite: (ev) => { seen.push(ev.previousState); return ev; },
      afterMerge: (ev) => { seen.push(ev.result); },
    };
    const store = newStore();
    store.setField("t", "1", "other", 1);
    store.use(plugin);
    // A record delete can name a field too.
    store.applyChanges([change({ table: "t", field: name, crdt_type: "lww", tombstone: true })]);
    store.setField("t", "1", name, 1);
    expect(seen).toEqual([undefined, null]);
  });

  it("can be a path that stays deleted when compaction drops another", () => {
    const deleted = Object.fromEntries([["old", h(1)], [name, h(9)]]);
    const { state, dropped } = compactDocumentState({ fields: {}, deleted }, h(5));
    expect(dropped).toBe(1);
    expect(text(state)).toBe(text({ fields: {}, deleted: rec(name, h(9)) }));
  });

  it("can be a path this device sets, changes and undoes", () => {
    const store = newStore();
    const f = () => text(store.getDocument<{ f: unknown }>("t", "1")!.f);
    store.setDocumentField("t", "1", "f", name, 1);
    store.setDocumentField("t", "1", "f", name, 2);
    expect(f()).toBe(text(rec(name, 2)));
    store.undo();
    expect(f()).toBe(text(rec(name, 1)));
    store.undo();
    expect(f()).toBe("{}");
  });

  it("undoing the first write of a path only removes that path", () => {
    const store = newStore();
    store.setDocumentField("t", "1", "f", "other", 1);
    const before = store.pendingCount;
    store.setDocumentField("t", "1", "f", name, 2);
    store.undo();
    const undone = store.getPendingChanges().slice(before + 1);
    expect(undone.map((c) => [c.tombstone, c.value])).toEqual([[true, { path: name }]]);
  });

  it("survives loading, also when an edit arrives before the load", async () => {
    const saved = newStore();
    saved.applyChanges([change({ field: name, crdt_type: "counter", counter_delta: { inc: 2, dec: 0 } })]);
    const doc = stored(Object.values(saved.exportTable("t"))[0]);
    const load = (): StorageAdapter => ({
      loadState: async () => new Map([["t", new Map([["1", stored(doc)]])]]),
      saveDocument: async () => {}, deleteDocument: async () => {},
      loadPendingChanges: async () => [], savePendingChanges: async () => {},
    });
    const value = (s: CRDTStore) => text(s.getDocument("t", "1"));
    const want = (v: number) => text({ _table: "t", _pk: "1", ...rec(name, v) });

    const plain = newStore("me", load());
    await plain.ready;
    expect(value(plain)).toBe(want(2));

    const early = newStore("me", load());
    early.applyChanges([change({ field: name, crdt_type: "counter", node_id: "b", counter_delta: { inc: 5, dec: 0 } })]);
    await early.ready;
    expect(value(early)).toBe(want(7));

    // The stored record has other fields only.
    const other = newStore("me", { ...load(), loadState: async () =>
      new Map([["t", new Map([["1", { ...stored(doc), fields: {} } as DocumentState]])]]) });
    other.applyChanges([change({ field: name, crdt_type: "lww", value: 1 })]);
    await other.ready;
    expect(value(other)).toBe(want(1));
  });

  it("survives compaction", () => {
    const store = newStore();
    store.setField("t", "1", name, 5);
    store.insertIntoList("t", "1", "l", "x");
    store.deleteFromList("t", "1", "l", store.getListNodeIds("t", "1", "l")[0]);
    expect(store.compact(h(Number.MAX_SAFE_INTEGER * 1000))).toBeGreaterThan(0);
    expect(text(store.getDocument("t", "1"))).toBe(text({ _table: "t", _pk: "1", l: [], ...rec(name, 5) }));
  });

  it("can be a node id in a counter another device sends", () => {
    const sent = { inc: rec(name, 5), dec: rec(name, 2) };
    const merged = mergeCounter({ inc: { a: 1, ...rec(name, 4) }, dec: {} }, sent);
    expect(text(merged)).toBe(text({ inc: { a: 1, ...rec(name, 5) }, dec: rec(name, 2) }));
    expect(text(mergeCounter({ inc: {}, dec: {} }, sent))).toBe(text(sent));
  });

  // Element keys are JSON, so only another engine or a hostile peer sends these.
  it("can be a raw key in a set another device sends", () => {
    const tag = (ts: number): ORSetTag => ({ node: "a", hlc: h(ts) });
    const sent: ORSetState = { entries: { ...rec(name, [tag(1)]), '"q"': [tag(1)] }, removed: rec(name, true) };
    const merged = mergeSet({ entries: { '"z"': [tag(2)] }, removed: {} }, sent);
    expect(text(merged)).toBe(text({ entries: { '"z"': [tag(2)], ...sent.entries }, removed: sent.removed }));
    expect(text(mergeSet(sent, sent))).toBe(text(sent));
    expect(setElements(merged)).toEqual(["q", "z", name]);

    // Next to a key that has to be rewritten.
    const old: ORSetState = { ...sent, entries: { ...sent.entries, '"a<b"': [tag(1)] } };
    expect(text(canonicalSetState(old)))
      .toBe(text({ entries: { ...sent.entries, '"a\\u003cb"': [tag(1)] }, removed: sent.removed }));

    // Next to a tag that compaction drops.
    const gone: ORSetState = { entries: { ...sent.entries, '"d"': [tag(3)] },
      removed: { ...sent.removed, '"d"|a:HLC{ts:3 c:0 node:a}': true } };
    const compacted = compactSetState(gone, h(9));
    expect(compacted.dropped).toBe(1);
    expect(text(compacted.state)).toBe(text(sent));
  });

  it("leaves the objects it returns with their usual prototype", () => {
    const store = newStore();
    const value = { polluted: true };
    store.applyChanges([
      change({ table: name, pk: name, field: name, crdt_type: "lww", value }),
      change({ table: name, pk: name, crdt_type: "document", value: { path: name, value } }),
    ]);
    const doc = store.getDocument<{ f: object }>(name, name)!;
    const state: StateSnapshot = store.exportState();
    const docState = Object.values(store.exportTable(name))[0].fields.f.doc_state!;
    for (const o of [doc, doc.f, state.tables, store.exportTable(name), documentResolve(docState)]) {
      expect(Object.getPrototypeOf(o)).toBe(Object.prototype);
      expect("polluted" in o).toBe(false);
    }
  });
});

// Before names were looked up safely, a path delete in a field named
// "__proto__" was stored as a field with nothing in it.
describe("a record an older version saved with an empty field", () => {
  const good = { type: "lww", hlc: h(1), node_id: "a", value: 1 };
  const broken = (): DocumentState => JSON.parse(
    `{"table":"t","pk":"1","tombstone":false,"fields":{"__proto__":{},"other":${JSON.stringify(good)}}}`);
  const next = change({ field: "__proto__", crdt_type: "lww", value: 2 });
  const want = text({ _table: "t", _pk: "1", other: 1, ...rec("__proto__", 2) });

  it("loads with everything else, and still sends what was pending", async () => {
    const mine = change({ pk: "2", crdt_type: "lww", node_id: "me", value: "mine" });
    const store = newStore("me", {
      loadState: async () => new Map([["t", new Map([["1", broken()], ["3", { ...broken(), pk: "3" }]])]]),
      saveDocument: async () => {}, deleteDocument: async () => {},
      loadPendingChanges: async () => [mine], savePendingChanges: async () => {},
    });
    await store.ready;
    expect(store.getPendingChanges()).toEqual([mine]);
    expect(store.getCollection("t").map(text)).toEqual(
      ["1", "3"].map((pk) => text({ _table: "t", _pk: pk, other: 1 })));
    store.applyChanges([next]);
    expect(text(store.getDocument("t", "1"))).toBe(want);
  });

  it("imports, and takes the field from the next change", () => {
    const store = newStore();
    store.importState({ version: 1, nodeId: "me", timestamp: 0, tables: { t: { "1": broken() } }, pending: [] });
    expect(text(store.getDocument("t", "1"))).toBe(text({ _table: "t", _pk: "1", other: 1 }));
    store.applyChanges([next]);
    expect(text(store.getDocument("t", "1"))).toBe(want);
  });
});

// A record could also be saved with part of the value of its "__proto__"
// field as the state of a field named "value".
describe.each<object | null>([
  null, {}, { type: "note" }, { value: 1 }, { type: "note", value: 1 }, { type: "lww", value: 1, hlc: null },
  { type: "counter" }, { type: "counter", counter_state: 1 }, { type: "set", set_state: 1 }, { type: "text", text_state: 1 },
  { type: "list", list_state: { nodes: { x: 1 } } }, { list_state: { nodes: { x: null } } },
])(
  "a record an older version saved with a field without a clock, %j", (state) => {
    const good: FieldState = { type: "lww", hlc: h(1), node_id: "a", value: 1 };
    const broken = (): DocumentState => JSON.parse(JSON.stringify(
      { table: "t", pk: "1", tombstone: false, fields: { other: good, value: state } }));
    const snapshot = (): StateSnapshot =>
      ({ version: 1, nodeId: "x", timestamp: 0, tables: { t: { "1": broken() } }, pending: [] });
    const next = change({ field: "value", crdt_type: "lww", value: 4 });
    const disk = (doc?: DocumentState) => {
      const docs = new Map(doc ? [[doc.pk, doc]] : []);
      return {
        loadState: async () => new Map([["t", structuredClone(docs)]]),
        saveDocument: async (_t: string, pk: string, d: DocumentState) => { docs.set(pk, structuredClone(d)); },
        deleteDocument: async () => {},
        loadPendingChanges: async () => [change({ pk: "2", crdt_type: "lww", node_id: "me", value: "mine" })],
        savePendingChanges: async () => {},
      };
    };

    it("loads without the field, and still sends what was pending", async () => {
      const store = newStore("me", disk(broken()));
      await store.ready;
      expect(store.pendingCount).toBe(1);
      expect(store.getDocument("t", "1")).toEqual({ _table: "t", _pk: "1", other: 1 });
      store.applyChanges([next]);
      expect(store.getDocument("t", "1")).toMatchObject({ value: 4 });
    });

    it("imports, takes the next change, and starts again", async () => {
      const storage = disk();
      const store = newStore("me", storage);
      await store.ready;
      store.importState(snapshot());
      await store.flushPersistence();
      const again = newStore("me", storage);
      await again.ready;
      for (const s of [store, again]) {
        // The field next to it keeps its own clock.
        expect(s.exportTable("t")["1"].fields).toEqual({ other: good });
        s.applyChanges([next]);
        expect(s.getDocument("t", "1")).toEqual({ _table: "t", _pk: "1", other: 1, value: 4 });
      }
    });

    it("imports, and then takes every change as if the field had never been there", () => {
      const at = { field: "value", hlc: h(9) };
      const changes: Parameters<typeof change>[0][][] = [
        [{ crdt_type: "counter", counter_delta: { inc: 2, dec: 0 } }],
        [{ crdt_type: "set", set_op: { op: "add", elements: ["x"] } }],
        [{ crdt_type: "text", text_op: { op: "insert", origin: h(9), content: "hi" } }],
        [{ crdt_type: "document", tombstone: true, value: { path: "b" } },
          { crdt_type: "document", hlc: h(5), value: { path: "b", value: 2 } }],
      ];
      for (const some of changes) {
        const [store, clean] = [newStore(), newStore()];
        store.importState(snapshot());
        const { value: _, ...fields } = broken().fields;
        clean.importState({ ...snapshot(), tables: { t: { "1": { ...broken(), fields } } } });
        for (const s of [store, clean]) for (const c of some) s.applyChanges([change({ ...at, ...c })]);
        expect(store.exportTable("t")).toEqual(clean.exportTable("t"));
        expect(store.getDocument("t", "1")).toEqual(clean.getDocument("t", "1"));
      }
    });

    it("keeps the value on disk when it is imported before the store has loaded", async () => {
      const real = { ...good, hlc: h(7), value: "real" };
      const storage = disk({ ...broken(), fields: { other: good, value: real } });
      const store = newStore("me", storage);
      store.importState(snapshot());
      await store.ready;
      await store.flushPersistence();
      expect((await storage.loadState()).get("t")!.get("1")!.fields.value).toEqual(real);
    });
  });

describe("records that need no repair", () => {
  const good: FieldState = { type: "lww", hlc: h(1), node_id: "a", value: 1 };
  const snapshot = (fields: unknown): StateSnapshot => JSON.parse(JSON.stringify({
    version: 1, nodeId: "x", timestamp: 0,
    tables: { t: { "1": { table: "t", pk: "1", tombstone: false, fields }, "2": { table: "t", pk: "2", tombstone: false, fields: { a: good } } } },
    pending: [change({ crdt_type: "lww", value: 1 })],
  }));

  const eachField = (doc: DocumentState, f: (v: never) => unknown) => ({
    ...doc, fields: Object.fromEntries(Object.entries(doc.fields).map(([k, v]) => [k, f(v as never)])),
  }) as DocumentState;
  const hidden = (v: unknown) => [...JSON.stringify(v)].reverse().join("");
  const shown = (v: string) => JSON.parse([...v].reverse().join(""));
  const ways: [string, StorePlugin & StorageHook][] = [
    ["each field as text", {
      name: "crypt",
      beforePersist: (_t, _p, doc) => eachField(doc, hidden),
      afterHydrate: (_t, _p, doc) => eachField(doc, shown),
    }],
    ["each field inside another object", {
      name: "crypt",
      beforePersist: (_t, _p, doc) => eachField(doc, (v) => ({ data: hidden(v) })),
      afterHydrate: (_t, _p, doc) => eachField(doc, (v: { data: string }) => shown(v.data)),
    }],
    ["all fields as one text", {
      name: "crypt",
      beforePersist: (_t, _p, doc) => ({ ...doc, fields: hidden(doc.fields) as never }),
      afterHydrate: (_t, _p, doc) => ({ ...doc, fields: shown(doc.fields as never) }),
    }],
  ];

  it.each(ways)("load when a plugin stores %s", async (_way, plugin) => {
    const saved = new Map<string, DocumentState>();
    const open = async () => {
      const store = newStore("me", {
        loadState: async () => new Map([["t", structuredClone(saved)]]),
        saveDocument: async (_t, pk, doc) => { saved.set(pk, structuredClone(doc)); },
        deleteDocument: async () => {}, loadPendingChanges: async () => [], savePendingChanges: async () => {},
      });
      store.use(plugin);
      await store.ready;
      return store;
    };
    const first = await open();
    first.setField("t", "1", "title", "hello");
    first.setField("t", "1", "n", 1);
    await first.flushPersistence();
    const second = await open();
    expect(second.getDocument("t", "1")).toMatchObject({ title: "hello", n: 1 });
    second.setField("t", "1", "n", 2);
    await second.flushPersistence();
    expect((await open()).getDocument("t", "1")).toMatchObject({ title: "hello", n: 2 });

    // An empty field shows only once the plugin has read the record.
    const empty = JSON.parse(`{"table":"t","pk":"1","tombstone":false,"fields":{"__proto__":{},"other":${JSON.stringify(good)}}}`);
    saved.set("1", plugin.beforePersist!("t", "1", empty));
    expect(text((await open()).getDocument("t", "1"))).toBe(text({ _table: "t", _pk: "1", other: 1 }));
  });

  it("load as the very object a plugin gave", async () => {
    class Loaded {
      tombstone = false;
      constructor(public fields: DocumentState["fields"], private key: string) {}
      get table() { return "t"; }
      get pk() { return this.key; }
    }
    const store = newStore("me", {
      loadState: async () => new Map([["t", new Map([["1", { table: "t", pk: "1", tombstone: false, fields: { a: good } }]])]]),
      saveDocument: async () => {}, deleteDocument: async () => {},
      loadPendingChanges: async () => [], savePendingChanges: async () => {},
    });
    const plugin: StorePlugin & StorageHook = { name: "p", afterHydrate: (_t, pk, doc) => new Loaded(doc.fields, pk) };
    store.use(plugin);
    await store.ready;
    expect(store.getDocument("t", "1")).toEqual({ _table: "t", _pk: "1", a: 1 });
  });

  describe("lists", () => {
    const id = h(1, "a");
    const node = { id, parent_id: h(0, ""), value: "x", tombstone: false, node_id: "a" };
    const key = "HLC{ts:1 c:0 node:a}";
    const open = async (nodes: object, plugin?: StorePlugin & StorageHook) => {
      const doc: DocumentState = JSON.parse(JSON.stringify({
        table: "t", pk: "1", tombstone: false, fields: { l: { type: "list", hlc: id, node_id: "a", list_state: { nodes } } },
      }));
      const store = newStore("me", {
        loadState: async () => new Map([["t", new Map([["1", doc]])]]),
        saveDocument: async () => {}, deleteDocument: async () => {},
        loadPendingChanges: async () => [], savePendingChanges: async () => {},
      });
      if (plugin) store.use(plugin);
      await store.ready;
      return store;
    };
    const nodesOf = (store: CRDTStore) => store.exportTable("t")["1"].fields.l.list_state!.nodes;

    it.each([key, "1:0:a"])("load with a node under %s", async (stored) => {
      const store = await open({ [stored]: node });
      expect(nodesOf(store)).toEqual({ [key]: node });
      expect(store.getDocument("t", "1")).toMatchObject({ l: ["x"] });
    });

    it("load next to something that is no node, which stays as it was", async () => {
      expect(nodesOf(await open({ bad: 1, none: null, "1:0:a": node }))).toEqual({ bad: 1, none: null, [key]: node });
    });

    it("load when a plugin stores each node as text", async () => {
      const store = await open({ [key]: hidden(node) }, {
        name: "crypt",
        afterHydrate: (_t, _p, doc) => eachField(doc, (fs: FieldState) => ({
          ...fs, list_state: { nodes: Object.fromEntries(Object.entries(fs.list_state!.nodes).map(([k, v]) => [k, shown(v as never)])) },
        })),
      });
      expect(store.getDocument("t", "1")).toMatchObject({ l: ["x"] });
    });

    it.each<[string, (id: string) => HLC]>([
      ["text", (id) => JSON.parse(id)],
      ["a number", (id) => h(Number(id))],
      ["an object of its own", (id) => { const { t, n } = id as unknown as { t: number; n: string }; return h(t, n); }],
    ])("load when a plugin stores each id as %s", async (how, shownId) => {
      const stored = { text: JSON.stringify(node.id), "a number": Number(node.id.ts), "an object of its own": { t: node.id.ts, n: node.id.node } }[how];
      const store = await open({ [key]: { ...node, id: stored } }, {
        name: "ids",
        afterHydrate: (_t, _p, doc) => eachField(doc, (fs: FieldState) => ({
          ...fs, list_state: { nodes: Object.fromEntries(Object.entries(fs.list_state!.nodes).map(([k, v]) => [k, { ...v, id: shownId(v.id as never) }])) },
        })),
      });
      expect(store.getDocument("t", "1")).toMatchObject({ l: ["x"] });
    });
  });

  it.each([["null", null], ["missing", undefined]])("import when the fields are %s", (_how, fields) => {
    const store = newStore();
    store.importState(snapshot(fields));
    expect(store.getDocument("t", "2")).toMatchObject({ a: 1 });
    expect(store.pendingCount).toBe(1);
  });

  it("import around a record that is null", () => {
    const store = newStore();
    const { tables, ...rest } = snapshot({});
    store.importState({ ...rest, tables: { t: { "0": null as never, ...tables.t } } });
    expect(store.getDocument("t", "2")).toMatchObject({ a: 1 });
    expect(store.pendingCount).toBe(1);
  });

  it("import exactly the fields that have a clock", () => {
    const store = newStore();
    store.importState(snapshot(Object.fromEntries<unknown>([
      ["none", null], ["__proto__", { ...good, value: "kept" }], ["empty", {}], ["bare", { value: 5 }],
      ["typed", { type: "counter" }], ["timed", { hlc: h(1) }],
    ])));
    expect(Object.keys(store.exportTable("t")["1"].fields)).toEqual(["__proto__", "timed"]);
    expect(text(store.getDocument("t", "1"))).toBe(text(
      { _table: "t", _pk: "1", ...rec("__proto__", "kept"), timed: undefined }));
    expect(store.pendingCount).toBe(1);
  });

  it("import as a copy", () => {
    const store = newStore();
    const given = snapshot({ a: good });
    store.importState(given);
    given.tables.t["1"].fields.a.value = 2;
    expect(store.getDocument("t", "1")).toMatchObject({ a: 1 });
  });
});

describe("the code around those lookups", () => {
  const fs = (type: FieldState["type"], rest: Partial<FieldState> = {}): FieldState =>
    ({ type, hlc: h(1), node_id: "a", ...rest });

  it("shows an empty value for a field that has no state yet", () => {
    const types = ["lww", "counter", "set", "list", "document", "text"] as const;
    const fields = Object.fromEntries(types.map((type) => [type, fs(type)]));
    expect(documentResolve({ fields })).toEqual(
      { lww: undefined, counter: 0, set: [], list: [], document: {}, text: "" });
  });

  it("keeps an element removed when another state says it is not", () => {
    const entries = { '"x"': [{ node: "a", hlc: h(1) }] };
    const key = '"x"|a:HLC{ts:1 c:0 node:a}';
    const merged = mergeSet({ entries, removed: { [key]: true } }, { entries, removed: { [key]: false } });
    expect(merged.removed).toEqual({ [key]: true });
    expect(setElements(merged)).toEqual([]);
  });

  it("lets a field replace the metadata of a record, in its place", () => {
    const store = newStore();
    store.setField("t", "1", "a", 1);
    store.setField("t", "1", "_table", "x");
    expect(JSON.stringify(store.getDocument("t", "1"))).toBe('{"_table":"x","_pk":"1","a":1}');
  });

  it("exports copies", () => {
    const store = newStore();
    store.setField("t", "1", "a", { n: 1 });
    (store.exportTable("t")["1"].fields.a.value as { n: number }).n = 2;
    (store.exportState().tables.t["1"].fields.a.value as { n: number }).n = 3;
    expect(store.getDocument("t", "1")).toMatchObject({ a: { n: 1 } });
  });

  it("undoes the first count of a field", () => {
    const store = newStore();
    store.decrementCounter("t", "1", "f", 2);
    store.undo();
    expect(store.getDocument("t", "1")).toMatchObject({ f: 0 });
  });

  it("has nothing to undo when a plugin took the counts out", () => {
    const store = newStore();
    const plugin: StorePlugin & WriteHook = {
      name: "p",
      beforeWrite: (ev) => ({ ...ev, change: { ...ev.change, counter_delta: undefined } }),
    };
    store.use(plugin);
    store.incrementCounter("t", "1", "f");
    expect(store.undo()).toBe(true);
    expect(store.pendingCount).toBe(1);
  });

  it("compacts deleted text along with the rest of the document", () => {
    const store = newStore();
    store.insertText("t", "1", "f", 0, "gone, kept");
    store.deleteText("t", "1", "f", 0, 6);
    expect(store.compact(h(Number.MAX_SAFE_INTEGER * 1000))).toBe(1);
    expect(store.getText("t", "1", "f")).toBe("kept");
    // Nothing is left to drop.
    store.setField("t", "1", "other", 1);
    store.insertIntoList("t", "1", "l", 1);
    store.deleteFromList("t", "1", "l", store.getListNodeIds("t", "1", "l")[0]);
    expect(store.compact(h(Number.MAX_SAFE_INTEGER * 1000))).toBe(1);
    expect(store.getText("t", "1", "f")).toBe("kept");
  });

  it("keeps an odd name when another field of the record is compacted", () => {
    const fields: Record<string, FieldState> = Object.fromEntries([
      ["__proto__", fs("lww", { value: 1 })],
      ["d", fs("document", { doc_state: { fields: {}, deleted: { p: h(1) } } })],
    ]);
    const { doc, dropped } = compactDocument({ table: "t", pk: "1", fields, tombstone: false }, h(9));
    expect(dropped).toBe(1);
    expect(Object.keys(doc.fields)).toEqual(["__proto__", "d"]);
  });

  it("merges a whole state into a field of its own type", () => {
    const counter = (inc: Record<string, number>): FieldState =>
      ({ type: "counter", hlc: h(1), node_id: "a", counter_state: { inc, dec: {} } });
    const merged = mergeFullFieldState(counter(rec("__proto__", 1)), counter(rec("__proto__", 3)));
    expect(text(merged.counter_state)).toBe(text({ inc: rec("__proto__", 3), dec: {} }));
  });
});

describe("ownEntry", () => {
  it("finds what the record holds and nothing it inherits", () => {
    expect(ownEntry({ a: 1 }, "a")).toBe(1);
    expect(ownEntry(rec("__proto__", 1), "__proto__")).toBe(1);
    expect(ownEntry({}, "constructor")).toBeUndefined();
    expect(ownEntry(undefined, "a")).toBeUndefined();
  });
});
