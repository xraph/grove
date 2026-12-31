import { describe, it, expect } from "vitest";
import { act, renderHook } from "@testing-library/react";
import type { ReactNode } from "react";
import type { ReadHook, StorePlugin } from "../plugin.js";
import { CRDTProvider, useCRDTContext, useLWW, useNestedDocument } from "../react.js";

const HLC0 = { ts: "0", c: 0, node: "" };
const config = {
  nodeID: "me",
  tables: ["t"],
  transport: {
    pull: async () => ({ changes: [], latest_hlc: HLC0 }),
    push: async () => ({ merged: 0, latest_hlc: HLC0 }),
  },
  streaming: false as const,
  autoSync: false as const,
};
const wrapper = ({ children }: { children: ReactNode }) =>
  <CRDTProvider config={config}>{children}</CRDTProvider>;

describe.each(["constructor", "__proto__", "toString"])("hooks for a field named %s", (name) => {
  it("give nothing until it is written, then its value", () => {
    const { result } = renderHook(() => ({
      store: useCRDTContext().store,
      lww: useLWW("t", "1", name),
      nested: useNestedDocument("t", "2", name),
    }), { wrapper });
    expect(result.current.lww.value).toBeNull();
    expect(result.current.nested.data).toEqual({});

    // The record is there, the field is not.
    act(() => {
      result.current.store.setField("t", "1", "other", 1);
      result.current.store.setField("t", "2", "other", 1);
    });
    expect(result.current.lww.value).toBeNull();
    expect(Object.keys(result.current.nested.data)).toEqual([]);
    expect(typeof result.current.nested.data).toBe("object");
    expect(result.current.nested.data).not.toBe(Object.prototype);

    act(() => {
      result.current.store.setField("t", "1", name, "hi");
      result.current.store.setDocumentField("t", "2", name, "p", 1);
    });
    expect(result.current.lww.value).toBe("hi");
    expect(result.current.nested.data).toEqual({ p: 1 });
  });
});

it("hooks read a field that a plugin computes with a getter", () => {
  class Person {
    private home: { city: unknown };
    constructor(private doc: Record<string, unknown>) { this.home = { city: doc.city }; }
    get fullName() { return `${this.doc.first} Lovelace`; }
    get address() { return this.home; }
  }
  const { result } = renderHook(() => ({
    store: useCRDTContext().store,
    name: useLWW("t", "1", "fullName"),
    address: useNestedDocument("t", "1", "address"),
    inherited: useLWW("t", "1", "constructor"),
  }), { wrapper });
  const plugin: StorePlugin & ReadHook = {
    name: "person",
    // One instance per stored record, as a snapshot has to be.
    transformDocument: (_table, _pk, doc) => new Person(doc as Record<string, unknown>) as never,
  };
  act(() => {
    result.current.store.use(plugin);
    result.current.store.setField("t", "1", "first", "Ada");
    result.current.store.setField("t", "1", "city", "London");
  });
  expect(result.current.name.value).toBe("Ada Lovelace");
  expect(result.current.address.data).toEqual({ city: "London" });
  expect(result.current.inherited.value).toBeNull();
});
