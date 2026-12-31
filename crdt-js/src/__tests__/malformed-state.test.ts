/**
 * Counter, set and document states with parts missing or null, as servers up
 * to v1.10.6 store and send them. Replays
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

describe.each(cases.map((c): [string, typeof c] => [c.name, c]))("a damaged state: %s", (_name, c) => {
  const check = (store: CRDTStore): void => {
    expect(store.getDocument("t", "1")).toEqual({ _table: "t", _pk: "1", f: c.value });
    expect(store.exportTable("t")["1"].fields.f).toEqual(c.stored);

    // It takes edits like any other, and clears up like any other.
    if (c.change.crdt_type === "set") {
      store.addToSet("t", "1", "f", ["z"]);
      expect(store.getDocument("t", "1")!.f).toEqual([...(c.value as string[]), "z"]);
      store.removeFromSet("t", "1", "f", ["z"]);
    } else if (c.change.crdt_type === "counter") {
      store.incrementCounter("t", "1", "f", 3);
      expect(store.getDocument("t", "1")!.f).toBe((c.value as number) + 3);
      store.decrementCounter("t", "1", "f", 3);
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
    check(store);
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
    expect(usableState(copy(c.change.state!))).toEqual(c.stored);
    const whole = copy(c.stored);
    expect(usableState(whole)).toBe(whole);
  });
});

describe("a state that needs no repair", () => {
  it.each([
    ["counter", { counter_state: { inc: { a: 1 }, dec: {} } }],
    ["set", { set_state: { entries: { '"x"': [{ node: "a", hlc: h(1) }] }, removed: {} } }],
    ["document", { doc_state: { fields: { p: { type: "lww", hlc: h(1), node_id: "a", value: null } }, deleted: { q: h(2) } } }],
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
});
