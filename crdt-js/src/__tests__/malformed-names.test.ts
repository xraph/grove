/**
 * Damaged lists, texts and documents that a peer stored under a name every
 * object already has. Replays crdt/testdata/malformed_names_golden.json, which
 * the Go tests write. Regenerate it with
 * `UPDATE_GOLDEN=1 go test ./crdt/ -run TestMalformedNames_GoldenFixture`.
 */
import { describe, it, expect } from "vitest";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { HybridClock } from "../hlc.js";
import { compactListState } from "../compact.js";
import { listElements, listEntries, listNode, mergeListState } from "../merge.js";
import { CRDTStore } from "../store.js";
import { SyncEngine } from "../sync.js";
import { TransportError } from "../errors.js";
import type { CRDTClient } from "../client.js";
import type { ChangeRecord, HLC, RGAListState, StorageAdapter } from "../types.js";

const cases: { name: string; changes: ChangeRecord[]; value: unknown }[] = JSON.parse(readFileSync(
  fileURLToPath(new URL("../../../crdt/testdata/malformed_names_golden.json", import.meta.url)), "utf8"));
const names = ["constructor", "__proto__", "toString", "hasOwnProperty"];

const h = (ts: number, node = "a"): HLC => ({ ts: String(ts), c: 0, node });
const copy = <T>(v: T): T => JSON.parse(JSON.stringify(v));
const newStore = (storage?: StorageAdapter): CRDTStore =>
  new CRDTStore("me", new HybridClock("me"), storage, { persistDebounceMs: 0 });
const shown = (store: CRDTStore, field: string): unknown =>
  new Map(Object.entries(store.getDocument("t", "1") ?? {})).get(field);
const own = (v: unknown): [string, unknown][] => Object.entries(v as object).sort(([a], [b]) => (a < b ? -1 : 1));

describe("a damaged field under any name reads as Go reads it", () => {
  it("has fixtures", () => expect(cases.length).toBe(36));

  it.each(cases.map((c): [string, typeof c] => [c.name, c]))("%s", async (name, c) => {
    const field = c.changes[0].field;
    const check = (store: CRDTStore): void => {
      const value = shown(store, field);
      if (name.startsWith("document")) expect(own(value)).toEqual(own(c.value));
      else expect(value).toEqual(c.value);
    };
    const store = newStore();
    store.applyChanges(copy(c.changes));
    check(store);

    const imported = newStore();
    imported.importState(copy(store.exportState()));
    check(imported);

    // The damage may also be on this device's disk already.
    const saved = newStore();
    saved.applyChanges(copy(c.changes.slice(0, 1)));
    const loaded = newStore({
      loadState: async () => new Map([["t", new Map([["1", copy(saved.exportTable("t")["1"])]])]]),
      saveDocument: async () => {}, deleteDocument: async () => {},
      loadPendingChanges: async () => [], savePendingChanges: async () => {},
    });
    await loaded.ready;
    loaded.applyChanges(copy(c.changes.slice(1)));
    check(loaded);
    loaded.compact(h(100));
    check(loaded);
  });
});

describe.each(names)("a list field called %s", (name) => {
  const change = (ts: number, list_op: ChangeRecord["list_op"]): ChangeRecord =>
    ({ table: "t", pk: "1", field: name, crdt_type: "list", hlc: h(ts), node_id: "a", list_op });

  it("is not created by a list change the server refuses", () => {
    const store = newStore();
    store.applyChanges([change(5, { op: "delete" })]);
    expect(Object.keys(store.exportTable("t")["1"]?.fields ?? {})).toEqual([]);

    store.applyChanges([change(6, { op: "insert", value: "x" }), change(7, { op: "delete" })]);
    expect(shown(store, name)).toEqual(["x"]);
  });

  it("can be edited here, and undone", () => {
    const store = newStore();
    const added = store.insertIntoList("t", "1", name, "x");
    expect(() => store.deleteFromList("t", "1", name, h(0, ""))).toThrow("list delete missing node_id");
    store.deleteFromList("t", "1", name, added.hlc);
    expect(shown(store, name)).toEqual([]);
    store.undo();
    expect(shown(store, name)).toEqual(["x"]);
  });

  it("syncs the rest when the server refuses one of its changes", async () => {
    const store = newStore();
    const pushed: string[] = [];
    const client = {
      pull: async () => ({ changes: [], latest_hlc: h(1) }),
      push: async (changes: ChangeRecord[]) => {
        if (changes.some((c) => c.value === "bad")) throw new TransportError("refused", 422);
        pushed.push(...changes.map((c) => c.field));
        return { merged: changes.length, latest_hlc: h(1) };
      },
    } as unknown as CRDTClient;
    store.insertIntoList("t", "1", name, "x");
    store.setField("t", "1", "other", "bad");
    store.setField("t", "2", name, "good");
    const report = await new SyncEngine(client, store).sync();
    expect(report).toMatchObject({ pushed: 2, rejected: 1 });
    expect(pushed).toEqual([name, name]);
    expect(store.pendingCount).toBe(0);
  });
});

describe("list nodes that are no nodes", () => {
  const good = { id: h(1), node_id: "a", parent_id: h(0, ""), value: "x" };
  const key = "HLC{ts:1 c:0 node:a}";
  // What a plugin may store in place of a node, or an old version may have saved.
  const odd = { number: 1, text: "secret", empty: {}, gone: null, no_id: { value: "lost" }, null_id: { id: null } };
  const state = copy({ nodes: { [key]: good, ...odd } }) as unknown as RGAListState;

  it("are left out wherever a list is read, merged or compacted", () => {
    expect(listEntries(state).map(([k]) => k)).toEqual([key]);
    expect(listElements(state)).toEqual(["x"]);
    for (const k of Object.keys(odd)) expect(listNode(state, k)).toBeUndefined();
    expect(listNode(state, key)).toEqual(good);
    for (const merged of [mergeListState(state, { nodes: {} }), mergeListState({ nodes: {} }, state)]) {
      expect(Object.keys(merged.nodes)).toEqual([key]);
    }
    expect(compactListState(state, h(100))).toEqual({ state, dropped: 0 });
  });

  it.each(names)("and neither is what an object inherits as %s", (name) => {
    expect(listNode(state, name)).toBeUndefined();
  });
});
