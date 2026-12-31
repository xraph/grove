/**
 * React hooks for Grove CRDT.
 *
 * Provides hooks for CRDT state management, document subscriptions,
 * field-level operations, and sync status. Import from "@grove-js/crdt/react".
 *
 * @example
 * ```tsx
 * import { CRDTProvider, useDocument } from "@grove-js/crdt/react";
 *
 * function App() {
 *   return (
 *     <CRDTProvider config={{ baseURL: "/sync", nodeID: "browser-1", tables: ["documents"] }}>
 *       <DocumentView />
 *     </CRDTProvider>
 *   );
 * }
 *
 * function DocumentView() {
 *   const { data, update } = useDocument<{ title: string }>("documents", "doc-1");
 *   return <input value={data?.title ?? ""} onChange={e => update("title", e.target.value)} />;
 * }
 * ```
 */

import {
  createContext,
  useContext,
  useRef,
  useEffect,
  useState,
  useCallback,
  useSyncExternalStore,
} from "react";
import type { ReactNode } from "react";

import { CRDTClient } from "./client.js";
import { CollaborationSession } from "./collaboration.js";
import type { CollaborationOptions } from "./collaboration.js";
import { ownEntry } from "./immutable.js";
import { CRDTStore } from "./store.js";
import { SyncEngine } from "./sync.js";
import {
  RoomClient,
  documentRoomId,
  randomColor,
} from "./room.js";
import type {
  CursorPosition,
  ParticipantData,
  RoomInfo,
  RoomClientConfig,
} from "./room.js";
import type {
  CRDTClientConfig,
  StreamConfig,
  StreamSubscription,
  PresenceState,
  ChangeRecord,
  SyncStatus,
  HLC,
  TextRef,
  TextDeltaSegment,
} from "./types.js";

/** Shared empties — an inline [] or {} in getSnapshot is a fresh reference
 *  every call, which is exactly the loop useSyncExternalStore warns about.
 *  Frozen because these are handed out through non-readonly public return
 *  types (UseListReturn.items, UseSetReturn.elements, etc.) — without the
 *  freeze, a consumer calling .push() on an empty result would silently
 *  mutate the shared singleton and corrupt every other empty render in the
 *  app. Freezing turns that silent corruption into an immediate TypeError. */
const EMPTY_ARRAY: never[] = Object.freeze([]) as never[];
const EMPTY_HLC_ARRAY: HLC[] = Object.freeze([]) as unknown as HLC[];
const EMPTY_OBJECT: Record<string, never> = Object.freeze({}) as Record<string, never>;

/**
 * A field of a resolved record. A plugin may compute one with a getter, which
 * the record inherits. A name that every object has must be the record's own.
 */
function readField(doc: Record<string, unknown> | null, field: string): unknown {
  return field in Object.prototype ? ownEntry(doc ?? undefined, field) : doc?.[field];
}

// --- Context ---

/** Values provided by CRDTProvider. Exported alongside useCRDTContext,
 *  which returns it — a declaration file cannot name a private type. */
export interface CRDTContextValue {
  client: CRDTClient;
  store: CRDTStore;
  engine: SyncEngine;
  stream: StreamSubscription | null;
  sync: () => Promise<void>;
  status: SyncStatus;
  lastSyncTime: number | null;
  pendingCount: number;
}

const CRDTContext = createContext<CRDTContextValue | null>(null);

/**
 * Read the value provided by the nearest `<CRDTProvider>`.
 *
 * Exported because hooks like `usePlugin` and `useUndo` document it as the
 * way to reach the client, store, and engine from your own components.
 *
 * @throws Error when called outside a `<CRDTProvider>`.
 */
export function useCRDTContext(): CRDTContextValue {
  const ctx = useContext(CRDTContext);
  if (!ctx) {
    throw new Error(
      "CRDT hooks require a <CRDTProvider>. Wrap your component tree with <CRDTProvider config={...}>."
    );
  }
  return ctx;
}

// --- useCRDT ---

/** Configuration for useCRDT hook. */
export interface UseCRDTConfig extends CRDTClientConfig {
  /** Enable SSE streaming (default: true). */
  streaming?: boolean;
  /** Stream configuration. */
  streamConfig?: StreamConfig;
  /** Auto-sync on mount (default: true). */
  autoSync?: boolean;
  /** Periodic sync interval in ms (default: 30000). */
  syncInterval?: number;
}

/** Return type for useCRDT hook. */
export interface UseCRDTReturn {
  store: CRDTStore;
  client: CRDTClient;
  engine: SyncEngine;
  sync: () => Promise<void>;
  stream: StreamSubscription | null;
  status: SyncStatus;
  lastSyncTime: number | null;
  pendingCount: number;
}

/**
 * Initialize CRDTClient, CRDTStore, and optional SSE stream.
 *
 * This is the low-level hook. Most users should use CRDTProvider instead.
 */
export function useCRDT(config: UseCRDTConfig): UseCRDTReturn {
  const [status, setStatus] = useState<SyncStatus>("disconnected");
  const [lastSyncTime, setLastSyncTime] = useState<number | null>(null);
  const [pendingCount, setPendingCount] = useState(0);

  // Stable references for client and store.
  const clientRef = useRef<CRDTClient | null>(null);
  const storeRef = useRef<CRDTStore | null>(null);
  const streamRef = useRef<StreamSubscription | null>(null);

  if (!clientRef.current) {
    clientRef.current = new CRDTClient(config);
  }
  if (!storeRef.current) {
    storeRef.current = new CRDTStore(config.nodeID, clientRef.current.clock, config.storage);
  }

  const client = clientRef.current;
  const store = storeRef.current;

  // Stable SyncEngine, built once per hook instance and attached to the
  // store exactly once so presence/plugin routing and the in-flight guard
  // stay consistent across renders.
  const engineRef = useRef<SyncEngine | null>(null);
  if (!engineRef.current) {
    clientRef.current!.attachStore(storeRef.current!);
    engineRef.current = new SyncEngine(clientRef.current!, storeRef.current!);
  }
  const engine = engineRef.current;

  // Sync function: delegates the pull → apply → push → clear cycle to
  // SyncEngine, which snapshots pending changes before any await so
  // in-flight writes are never wiped by a concurrent push.
  const sync = useCallback(async () => {
    setStatus("syncing");
    try {
      await engine.sync();
      setPendingCount(store.pendingCount);
      setLastSyncTime(engine.lastSyncTime);
      setStatus("connected");
    } catch {
      setStatus("error");
    }
  }, [engine, store]);

  // Set up SSE streaming.
  useEffect(() => {
    if (config.streaming === false) return;

    const stream = client.stream(config.streamConfig);
    streamRef.current = stream;

    const off = stream.on((event) => {
      switch (event.type) {
        case "connected":
          setStatus("connected");
          break;
        case "disconnected":
          setStatus("disconnected");
          break;
        case "change":
          store.applyChanges([event.data]);
          break;
        case "changes":
          store.applyChanges(event.data);
          break;
        case "presence":
          client.applyPresenceEvent(event.data);
          break;
        case "error":
          // Don't change status to error for transient stream issues.
          break;
      }
    });

    stream.connect();

    return () => {
      off();
      stream.disconnect();
      streamRef.current = null;
    };
  }, [client, store, config.streaming, config.streamConfig]);

  // Periodic sync + resync on reconnect, after storage hydration completes.
  useEffect(() => {
    if (config.autoSync === false) return;
    let stop: (() => void) | undefined;
    let cancelled = false;
    void store.ready.then(() => {
      if (cancelled) return;
      void sync();
      stop = engine.start({ intervalMs: config.syncInterval });
    });
    return () => {
      cancelled = true;
      stop?.();
    };
  }, [config.autoSync, config.syncInterval, sync, store, engine]);

  // Track pending count changes.
  useEffect(() => {
    return store.subscribe(() => {
      setPendingCount(store.pendingCount);
    });
  }, [store]);

  return {
    store,
    client,
    engine,
    sync,
    stream: streamRef.current,
    status,
    lastSyncTime,
    pendingCount,
  };
}

// --- CRDTProvider ---

/** Props for CRDTProvider component. */
export interface CRDTProviderProps {
  config: UseCRDTConfig;
  children: ReactNode;
}

/**
 * React context provider for CRDT state.
 *
 * Wraps useCRDT and provides client, store, and sync functions
 * to all descendant components via context.
 *
 * @example
 * ```tsx
 * <CRDTProvider config={{ baseURL: "/sync", nodeID: "browser-1", tables: ["documents"] }}>
 *   <App />
 * </CRDTProvider>
 * ```
 */
export function CRDTProvider({ config, children }: CRDTProviderProps) {
  const value = useCRDT(config);
  return <CRDTContext.Provider value={value}>{children}</CRDTContext.Provider>;
}

// --- useDocument ---

/** Return type for useDocument hook. */
export interface UseDocumentReturn<T> {
  /** The resolved document data, or null if not found/tombstoned. */
  data: T | null;
  /** True during initial sync. */
  loading: boolean;
  /** Update a single LWW field on this document. */
  update: (field: string, value: unknown) => void;
  /** Delete this document (tombstone). */
  remove: () => void;
}

/**
 * Subscribe to a single document by table and primary key.
 *
 * @example
 * ```tsx
 * function DocView() {
 *   const { data, update } = useDocument<{ title: string }>("documents", "doc-1");
 *   if (!data) return <p>Loading...</p>;
 *   return <input value={data.title} onChange={e => update("title", e.target.value)} />;
 * }
 * ```
 */
export function useDocument<T = Record<string, unknown>>(
  table: string,
  pk: string
): UseDocumentReturn<T> {
  const { store, status } = useCRDTContext();

  const data = useSyncExternalStore(
    (cb) => store.subscribeDocument(table, pk, cb),
    () => store.getDocument<T>(table, pk),
    () => null // Server snapshot (SSR).
  );

  const update = useCallback(
    (field: string, value: unknown) => {
      store.setField(table, pk, field, value);
    },
    [store, table, pk]
  );

  const remove = useCallback(() => {
    store.deleteDocument(table, pk);
  }, [store, table, pk]);

  return {
    data,
    loading: status === "syncing" && data === null,
    update,
    remove,
  };
}

// --- useCollection ---

/** Return type for useCollection hook. */
export interface UseCollectionReturn<T> {
  /** Array of resolved documents in the table. */
  items: T[];
  /** True during initial sync. */
  loading: boolean;
  /** Create a new document with the given fields. */
  create: (pk: string, fields: Record<string, unknown>) => void;
  /** Trigger a manual sync for this table. */
  sync: () => Promise<void>;
}

/**
 * Subscribe to all documents in a table.
 *
 * @example
 * ```tsx
 * function DocList() {
 *   const { items, create } = useCollection<{ title: string }>("documents");
 *   return (
 *     <div>
 *       {items.map(doc => <div key={(doc as any)._pk}>{doc.title}</div>)}
 *       <button onClick={() => create("new-doc", { title: "Untitled" })}>New</button>
 *     </div>
 *   );
 * }
 * ```
 */
export function useCollection<T = Record<string, unknown>>(
  table: string
): UseCollectionReturn<T> {
  const { store, sync, status } = useCRDTContext();

  const items = useSyncExternalStore(
    (cb) => store.subscribeCollection(table, cb),
    () => store.getCollection<T>(table),
    () => EMPTY_ARRAY as T[] // Server snapshot (SSR).
  );

  const create = useCallback(
    (pk: string, fields: Record<string, unknown>) => {
      for (const [field, value] of Object.entries(fields)) {
        store.setField(table, pk, field, value);
      }
    },
    [store, table]
  );

  return {
    items,
    loading: status === "syncing" && items.length === 0,
    create,
    sync,
  };
}

// --- useLWW ---

/** Return type for useLWW hook. */
export interface UseLWWReturn<T> {
  /** The current field value, or null if not set. */
  value: T | null;
  /** Set the field to a new value. */
  set: (value: T) => void;
  /** The HLC of the current value. */
  hlc: HLC | null;
}

/**
 * Subscribe to a single LWW field on a document.
 *
 * @example
 * ```tsx
 * function TitleEditor() {
 *   const { value, set } = useLWW<string>("documents", "doc-1", "title");
 *   return <input value={value ?? ""} onChange={e => set(e.target.value)} />;
 * }
 * ```
 */
export function useLWW<T = unknown>(
  table: string,
  pk: string,
  field: string
): UseLWWReturn<T> {
  const { store } = useCRDTContext();

  const snapshot = useSyncExternalStore(
    (cb) => store.subscribeDocument(table, pk, cb),
    () => {
      const doc = store.getDocument<Record<string, unknown>>(table, pk);
      return doc ? (readField(doc, field) as T | undefined) ?? null : null;
    },
    () => null
  );

  const set = useCallback(
    (value: T) => {
      store.setField(table, pk, field, value);
    },
    [store, table, pk, field]
  );

  return { value: snapshot, set, hlc: null };
}

// --- useCounter ---

/** Return type for useCounter hook. */
export interface UseCounterReturn {
  /** The current counter value. */
  value: number;
  /** Increment by the given delta (default: 1). */
  increment: (delta?: number) => void;
  /** Decrement by the given delta (default: 1). */
  decrement: (delta?: number) => void;
  /** The HLC of the last update. */
  hlc: HLC | null;
}

/**
 * Subscribe to a counter field on a document.
 *
 * @example
 * ```tsx
 * function ViewCounter() {
 *   const { value, increment } = useCounter("documents", "doc-1", "view_count");
 *   return <button onClick={() => increment()}>Views: {value}</button>;
 * }
 * ```
 */
export function useCounter(
  table: string,
  pk: string,
  field: string
): UseCounterReturn {
  const { store } = useCRDTContext();

  const value = useSyncExternalStore(
    (cb) => store.subscribeDocument(table, pk, cb),
    () => {
      const doc = store.getDocument<Record<string, unknown>>(table, pk);
      return typeof doc?.[field] === "number" ? (doc[field] as number) : 0;
    },
    () => 0
  );

  const increment = useCallback(
    (delta?: number) => {
      store.incrementCounter(table, pk, field, delta);
    },
    [store, table, pk, field]
  );

  const decrement = useCallback(
    (delta?: number) => {
      store.decrementCounter(table, pk, field, delta);
    },
    [store, table, pk, field]
  );

  return { value, increment, decrement, hlc: null };
}

// --- useSet ---

/** Return type for useSet hook. */
export interface UseSetReturn<T> {
  /** The current elements in the set. */
  elements: T[];
  /** Add elements to the set. */
  add: (...items: T[]) => void;
  /** Remove elements from the set. */
  remove: (...items: T[]) => void;
  /** Check if an element is in the set. */
  has: (item: T) => boolean;
  /** The HLC of the last update. */
  hlc: HLC | null;
}

/**
 * Subscribe to a set field on a document.
 *
 * @example
 * ```tsx
 * function TagEditor() {
 *   const { elements, add, remove } = useSet<string>("documents", "doc-1", "tags");
 *   return (
 *     <div>
 *       {elements.map(tag => (
 *         <span key={tag}>
 *           {tag} <button onClick={() => remove(tag)}>×</button>
 *         </span>
 *       ))}
 *       <button onClick={() => add("new-tag")}>Add Tag</button>
 *     </div>
 *   );
 * }
 * ```
 */
export function useSet<T = unknown>(
  table: string,
  pk: string,
  field: string
): UseSetReturn<T> {
  const { store } = useCRDTContext();

  const elements = useSyncExternalStore(
    (cb) => store.subscribeDocument(table, pk, cb),
    () => {
      const doc = store.getDocument<Record<string, unknown>>(table, pk);
      return Array.isArray(doc?.[field]) ? (doc![field] as T[]) : (EMPTY_ARRAY as T[]);
    },
    () => EMPTY_ARRAY as T[]
  );

  const add = useCallback(
    (...items: T[]) => {
      store.addToSet(table, pk, field, items);
    },
    [store, table, pk, field]
  );

  const remove = useCallback(
    (...items: T[]) => {
      store.removeFromSet(table, pk, field, items);
    },
    [store, table, pk, field]
  );

  const has = useCallback(
    (item: T) => {
      return elements.some(
        (e) => JSON.stringify(e) === JSON.stringify(item)
      );
    },
    [elements]
  );

  return { elements, add, remove, has, hlc: null };
}

// --- useList ---

/** Return type for useList hook. */
export interface UseListReturn<T> {
  /** The ordered list of live (non-tombstoned) elements. */
  items: T[];
  /** Insert a value into the list. If afterId is provided, inserts after that node. */
  insert: (value: T, afterId?: HLC) => void;
  /** Remove a node from the list by its HLC node ID. */
  remove: (nodeId: HLC) => void;
  /** The ordered HLC node IDs corresponding to each item in items[]. */
  nodeIds: HLC[];
}

/**
 * Subscribe to a list (RGA) field on a document.
 *
 * @example
 * ```tsx
 * function TodoList() {
 *   const { items, insert, remove, nodeIds } = useList<string>("documents", "doc-1", "todos");
 *   return (
 *     <ul>
 *       {items.map((item, i) => (
 *         <li key={hlcString(nodeIds[i])}>
 *           {item} <button onClick={() => remove(nodeIds[i])}>x</button>
 *         </li>
 *       ))}
 *       <button onClick={() => insert("New item")}>Add</button>
 *     </ul>
 *   );
 * }
 * ```
 */
export function useList<T = unknown>(
  table: string,
  pk: string,
  field: string
): UseListReturn<T> {
  const { store } = useCRDTContext();

  const items = useSyncExternalStore(
    (cb) => store.subscribeDocument(table, pk, cb),
    () => {
      const doc = store.getDocument<Record<string, unknown>>(table, pk);
      const value = doc?.[field];
      return Array.isArray(value) ? (value as T[]) : EMPTY_ARRAY;
    },
    () => EMPTY_ARRAY as T[]
  );

  const nodeIds = useSyncExternalStore(
    (cb) => store.subscribeDocument(table, pk, cb),
    () => store.getListNodeIds(table, pk, field),
    () => EMPTY_HLC_ARRAY
  );

  const insert = useCallback(
    (value: T, afterId?: HLC) => {
      store.insertIntoList(table, pk, field, value, afterId);
    },
    [store, table, pk, field]
  );

  const remove = useCallback(
    (nodeId: HLC) => {
      store.deleteFromList(table, pk, field, nodeId);
    },
    [store, table, pk, field]
  );

  return { items, insert, remove, nodeIds };
}

// --- useText ---

/** Return type for useText hook. */
export interface UseTextReturn {
  /** The visible text. */
  text: string;
  /** Insert content at a visible character index. */
  insert: (index: number, content: string) => void;
  /** Delete `length` visible characters starting at index. */
  remove: (index: number, length: number) => void;
  /** Apply formatting attributes to a range (null value clears). */
  format: (index: number, length: number, attrs: Record<string, unknown>) => void;
  /** Quill-style attribute-run segments (computed on call). */
  getDelta: () => TextDeltaSegment[];
  /** Stable address of the char at index (cursor anchoring). */
  refAt: (index: number) => TextRef | null;
  /** Current index of a stable address (survives concurrent edits). */
  indexOf: (ref: TextRef) => number | null;
}

/**
 * Bind a collaborative text field.
 *
 * @example
 * ```tsx
 * function Editor() {
 *   const { text, insert, remove } = useText("notes", "n1", "body");
 *   // wire to a textarea/editor of your choice
 * }
 * ```
 */
export function useText(
  table: string,
  pk: string,
  field: string
): UseTextReturn {
  const { store } = useCRDTContext();

  const text = useSyncExternalStore(
    (cb) => store.subscribeDocument(table, pk, cb),
    () => store.getText(table, pk, field),
    () => ""
  );

  const insert = useCallback(
    (index: number, content: string) => {
      store.insertText(table, pk, field, index, content);
    },
    [store, table, pk, field]
  );
  const remove = useCallback(
    (index: number, length: number) => {
      store.deleteText(table, pk, field, index, length);
    },
    [store, table, pk, field]
  );
  const format = useCallback(
    (index: number, length: number, attrs: Record<string, unknown>) => {
      store.formatText(table, pk, field, index, length, attrs);
    },
    [store, table, pk, field]
  );
  const getDelta = useCallback(
    () => store.getTextDelta(table, pk, field),
    [store, table, pk, field]
  );
  const refAt = useCallback(
    (index: number) => store.getTextRefAt(table, pk, field, index),
    [store, table, pk, field]
  );
  const indexOf = useCallback(
    (ref: TextRef) => store.getTextIndexOf(table, pk, field, ref),
    [store, table, pk, field]
  );

  return { text, insert, remove, format, getDelta, refAt, indexOf };
}

// --- useNestedDocument ---

/** Return type for useNestedDocument hook. */
export interface UseNestedDocumentReturn<T> {
  /** The resolved nested document data. */
  data: T;
  /** Set a field within the nested document. */
  set: (path: string, value: unknown) => void;
  /** Remove a field from the nested document. */
  remove: (path: string) => void;
}

/**
 * Subscribe to a nested document CRDT field on a document.
 *
 * @example
 * ```tsx
 * function MetadataEditor() {
 *   const { data, set, remove } = useNestedDocument<{ author: string; tags: string[] }>(
 *     "documents", "doc-1", "metadata"
 *   );
 *   return (
 *     <div>
 *       <input value={data.author ?? ""} onChange={e => set("author", e.target.value)} />
 *       <button onClick={() => remove("tags")}>Clear Tags</button>
 *     </div>
 *   );
 * }
 * ```
 */
export function useNestedDocument<T = Record<string, unknown>>(
  table: string,
  pk: string,
  field: string
): UseNestedDocumentReturn<T> {
  const { store } = useCRDTContext();

  const data = useSyncExternalStore(
    (cb) => store.subscribeDocument(table, pk, cb),
    () => {
      const doc = store.getDocument<Record<string, unknown>>(table, pk);
      return (readField(doc, field) ?? EMPTY_OBJECT) as T;
    },
    () => EMPTY_OBJECT as T
  );

  const set = useCallback(
    (path: string, value: unknown) => {
      store.setDocumentField(table, pk, field, path, value);
    },
    [store, table, pk, field]
  );

  const remove = useCallback(
    (path: string) => {
      store.deleteDocumentField(table, pk, field, path);
    },
    [store, table, pk, field]
  );

  return { data, set, remove };
}

// --- useSyncStatus ---

/** Return type for useSyncStatus hook. */
export interface UseSyncStatusReturn {
  /** Current sync connection status. */
  status: SyncStatus;
  /** Timestamp of the last successful sync (ms since epoch). */
  lastSyncTime: number | null;
  /** Number of pending local changes not yet pushed. */
  pendingCount: number;
  /** Trigger a manual sync. */
  sync: () => Promise<void>;
}

/**
 * Get the current sync status.
 *
 * @example
 * ```tsx
 * function StatusBar() {
 *   const { status, pendingCount, sync } = useSyncStatus();
 *   return (
 *     <div>
 *       Status: {status} | Pending: {pendingCount}
 *       <button onClick={sync}>Sync Now</button>
 *     </div>
 *   );
 * }
 * ```
 */
export function useSyncStatus(): UseSyncStatusReturn {
  const { status, lastSyncTime, pendingCount, sync } = useCRDTContext();
  return { status, lastSyncTime, pendingCount, sync };
}

// --- useStream ---

/** Return type for useStream hook. */
export interface UseStreamReturn {
  /** Whether the SSE stream is currently connected. */
  connected: boolean;
  /** The last change record received. */
  lastEvent: ChangeRecord | null;
  /** Disconnect the stream. */
  disconnect: () => void;
  /** Reconnect the stream. */
  reconnect: () => void;
}

/**
 * Access the SSE stream connection status and last event.
 *
 * @example
 * ```tsx
 * function StreamStatus() {
 *   const { connected, lastEvent } = useStream();
 *   return <div>Stream: {connected ? "🟢" : "🔴"}</div>;
 * }
 * ```
 */
export function useStream(): UseStreamReturn {
  const { stream } = useCRDTContext();
  const [connected, setConnected] = useState(false);
  const [lastEvent, setLastEvent] = useState<ChangeRecord | null>(null);

  useEffect(() => {
    if (!stream) return;

    const unsub = stream.on((event) => {
      switch (event.type) {
        case "connected":
          setConnected(true);
          break;
        case "disconnected":
          setConnected(false);
          break;
        case "change":
          setLastEvent(event.data);
          break;
        case "changes":
          if (event.data.length > 0) {
            setLastEvent(event.data[event.data.length - 1]);
          }
          break;
      }
    });

    setConnected(stream.connected);
    return unsub;
  }, [stream]);

  const disconnect = useCallback(() => {
    stream?.disconnect();
  }, [stream]);

  const reconnect = useCallback(() => {
    stream?.connect();
  }, [stream]);

  return { connected, lastEvent, disconnect, reconnect };
}

// --- useUndo ---

/** Return type for useUndo hook. */
export interface UseUndoReturn {
  /** Whether an undo operation is available. */
  canUndo: boolean;
  /** Whether a redo operation is available. */
  canRedo: boolean;
  /** Undo the last local mutation. */
  undo: () => void;
  /** Redo the last undone mutation. */
  redo: () => void;
}

/**
 * Subscribe to undo/redo state for a CRDTStore.
 *
 * Provides reactive `canUndo`/`canRedo` flags that update whenever the
 * store state changes, plus `undo()` and `redo()` action functions.
 *
 * @example
 * ```tsx
 * function UndoButtons() {
 *   const { store } = useCRDTContext();
 *   const { canUndo, canRedo, undo, redo } = useUndo(store);
 *   return (
 *     <div>
 *       <button onClick={undo} disabled={!canUndo}>Undo</button>
 *       <button onClick={redo} disabled={!canRedo}>Redo</button>
 *     </div>
 *   );
 * }
 * ```
 */
export function useUndo(store: CRDTStore): UseUndoReturn {
  const canUndo = useSyncExternalStore(
    (cb) => store.subscribe(cb),
    () => store.canUndo,
    () => false
  );

  const canRedo = useSyncExternalStore(
    (cb) => store.subscribe(cb),
    () => store.canRedo,
    () => false
  );

  const undo = useCallback(() => {
    store.undo();
  }, [store]);

  const redo = useCallback(() => {
    store.redo();
  }, [store]);

  return { canUndo, canRedo, undo, redo };
}

// --- usePlugin ---

/**
 * Register a CRDT store plugin with automatic cleanup on unmount.
 *
 * The plugin is registered when the component mounts and removed when
 * it unmounts. Use this for component-scoped plugins like validation,
 * logging, or computed fields.
 *
 * @example
 * ```tsx
 * function Editor() {
 *   const { store } = useCRDTContext();
 *
 *   usePlugin(store, {
 *     name: "title-validator",
 *     beforeWrite(ev) {
 *       if (ev.field === "title" && typeof ev.value === "string" && ev.value.length > 100) {
 *         console.warn("Title too long, truncating");
 *         return { ...ev, change: { ...ev.change, value: ev.value.slice(0, 100) } };
 *       }
 *       return ev;
 *     },
 *   });
 *
 *   usePlugin(store, {
 *     name: "conflict-logger",
 *     afterMerge(ev) {
 *       if (ev.conflictDetected) {
 *         console.log(`Conflict on ${ev.table}/${ev.pk}.${ev.field}, winner: ${ev.winnerNodeId}`);
 *       }
 *     },
 *   });
 *
 *   return <DocumentView />;
 * }
 * ```
 */
export function usePlugin(store: CRDTStore, plugin: import("./plugin.js").StorePlugin): void {
  const pluginRef = useRef(plugin);
  pluginRef.current = plugin;
  const name = plugin.name;

  useEffect(() => {
    store.use(pluginRef.current);
    return () => {
      store.removePlugin(name);
    };
  }, [store, name]);
}

// --- usePresence ---

/** Return type for usePresence hook. */
export interface UsePresenceReturn<T> {
  /** All other peers' presence for this topic (excludes self). */
  others: PresenceState<T>[];
  /** Update your own presence data for this topic. */
  updateMyPresence: (data: T) => void;
  /** Leave this topic (stops heartbeat, notifies server). */
  leave: () => void;
}

/**
 * Subscribe to presence for a topic with automatic join/leave lifecycle.
 *
 * Provides reactive access to other peers' presence and a function to
 * update your own presence. Automatically leaves the topic on unmount.
 *
 * PEERS WHO WERE ALREADY IDLE WHEN YOU JOINED WILL NOT APPEAR. This hook
 * goes through `client.updatePresence()`, which publishes but does not
 * seed: the stream only carries CHANGES, so a peer that is sitting still
 * stays invisible until it happens to move. Nothing re-seeds after a
 * reconnect either. Call `client.joinPresence(topic, data)` yourself on
 * entry (and again after a reconnect) if you need the full roster —
 * `updateMyPresence` deliberately stays on the cheap path, since seeding
 * on every keystroke would mean an HTTP GET per keystroke.
 *
 * @example
 * ```tsx
 * function Editor({ docId }: { docId: string }) {
 *   const { others, updateMyPresence } = usePresence<{
 *     name: string;
 *     cursor: { x: number; y: number } | null;
 *     isTyping: boolean;
 *   }>("documents:" + docId);
 *
 *   return (
 *     <div>
 *       {others.map(p => (
 *         <div key={p.node_id}>
 *           {p.data.name} {p.data.isTyping ? "is typing..." : ""}
 *         </div>
 *       ))}
 *       <textarea
 *         onKeyDown={() => updateMyPresence({ name: "Alice", cursor: null, isTyping: true })}
 *         onBlur={() => updateMyPresence({ name: "Alice", cursor: null, isTyping: false })}
 *       />
 *     </div>
 *   );
 * }
 * ```
 */
export function usePresence<T = Record<string, unknown>>(
  topic: string
): UsePresenceReturn<T> {
  const { client } = useCRDTContext();

  const others = useSyncExternalStore(
    (cb) => client.presence.subscribe(topic, cb),
    () => client.presence.getPresence<T>(topic),
    () => EMPTY_ARRAY as PresenceState<T>[]
  );

  const updateMyPresence = useCallback(
    (data: T) => {
      client.updatePresence(topic, data).catch(() => {});
    },
    [client, topic]
  );

  const leave = useCallback(() => {
    client.leavePresence(topic).catch(() => {});
  }, [client, topic]);

  // Auto-leave on unmount.
  useEffect(() => {
    return () => {
      client.leavePresence(topic).catch(() => {});
    };
  }, [client, topic]);

  return { others, updateMyPresence, leave };
}

// --- useDocumentPresence ---

/**
 * Convenience wrapper for usePresence scoped to a document (table + pk).
 *
 * Constructs the topic as "table:pk" automatically.
 *
 * @example
 * ```tsx
 * function DocEditor() {
 *   const { others, updateMyPresence } = useDocumentPresence<{
 *     name: string;
 *     color: string;
 *   }>("documents", "doc-1");
 *
 *   useEffect(() => {
 *     updateMyPresence({ name: "Alice", color: "#ff0000" });
 *   }, []);
 *
 *   return <AvatarStack users={others.map(p => p.data)} />;
 * }
 * ```
 */
export function useDocumentPresence<T = Record<string, unknown>>(
  table: string,
  pk: string
): UsePresenceReturn<T> {
  return usePresence<T>(`${table}:${pk}`);
}

// --- useRoom ---

/** Return type for useRoom hook. */
export interface UseRoomReturn<T extends ParticipantData = ParticipantData> {
  /** Other participants in the room (excludes self). */
  others: PresenceState<T>[];
  /** My current participant data. */
  self: T | null;
  /** Number of participants including self. */
  count: number;
  /** Update your cursor position. */
  updateCursor: (cursor: CursorPosition | null) => void;
  /** Update your typing status. */
  setTyping: (isTyping: boolean) => void;
  /** Update arbitrary presence data. */
  updatePresence: (data: Partial<T>) => void;
  /** Leave the room. */
  leave: () => void;
  /** Room info (null if not yet fetched). */
  room: RoomInfo | null;
}

/**
 * Hook for managing a room with cursor tracking and typing indicators.
 *
 * Auto-joins the room on mount and auto-leaves on unmount. Provides
 * reactive access to other participants and helpers for cursor/typing updates.
 *
 * @example
 * ```tsx
 * function Editor({ docId }: { docId: string }) {
 *   const { others, updateCursor, setTyping, count } = useRoom(
 *     `documents:${docId}`,
 *     { nodeId: "browser-1", name: "Alice", color: "#e57373" }
 *   );
 *
 *   return (
 *     <div>
 *       <div>{count} participant(s)</div>
 *       {others.map(p => (
 *         <div key={p.node_id}>
 *           {p.data.name} {p.data.is_typing ? "typing..." : ""}
 *         </div>
 *       ))}
 *       <textarea
 *         onKeyDown={() => setTyping(true)}
 *         onBlur={() => setTyping(false)}
 *         onMouseMove={e => updateCursor({ x: e.clientX, y: e.clientY })}
 *       />
 *     </div>
 *   );
 * }
 * ```
 */
export function useRoom<T extends ParticipantData = ParticipantData>(
  roomId: string,
  participant: { nodeId: string; name?: string; color?: string; avatar?: string },
  options: Omit<CollaborationOptions, "stream"> = {},
): UseRoomReturn<T> {
  const { client, stream } = useCRDTContext();
  if (participant.nodeId !== client.nodeID) {
    throw new Error("useRoom participant.nodeId must match the CRDTClient nodeID");
  }
  const [room, setRoom] = useState<RoomInfo | null>(null);
  const [selfData, setSelfData] = useState<T | null>(null);
  const sessionRef = useRef<CollaborationSession<T> | null>(null);
  const lifecycle = useRef<Promise<unknown>>(Promise.resolve());
  const leaveRef = useRef<(() => void) | null>(null);
  const onError = useRef(options.onError);
  onError.current = options.onError;
  const initialData = useRef<ParticipantData>({
    name: participant.name, color: participant.color ?? randomColor(), avatar: participant.avatar,
  });

  useEffect(() => {
    let mounted = true;
    let joined = false;
    const report = (error: unknown) => onError.current?.(error);
    const config = extractBaseURL(client);
    const rooms = config ? new RoomClient(config) : null;
    const session = new CollaborationSession(client, roomId, initialData.current as T, {
      updateInterval: options.updateInterval, typingTimeout: options.typingTimeout, onError: report,
    });
    sessionRef.current = session;
    setRoom(null);
    setSelfData(session.getSnapshot());
    const unsubscribe = session.subscribe(() => setSelfData(session.getSnapshot()));
    // Serialize join/leave across effect cleanup, including React StrictMode.
    // Register first so a room capacity rejection never publishes presence.
    const join = lifecycle.current.catch(report).then(async () => {
      if (!mounted) return;
      if (rooms) {
        const info = await rooms.joinRoom(roomId, client.nodeID, session.getSnapshot());
        joined = true;
        if (mounted) setRoom(info);
      }
      if (mounted) await session.start();
    });
    lifecycle.current = join.catch(error => {
      if (rooms && !joined) {
        if (mounted) setSelfData(null);
        void session.close();
      }
      report(error);
    });
    const stop = () => {
      if (!mounted) return;
      mounted = false;
      unsubscribe();
      if (sessionRef.current === session) sessionRef.current = null;
      const leave = session.close();
      lifecycle.current = Promise.allSettled([join, leave]).then(async results => {
        if (rooms && joined) await rooms.leaveRoom(roomId, client.nodeID);
        if (results[1].status === "rejected") report(results[1].reason);
      }).catch(report);
    };
    leaveRef.current = stop;
    return () => {
      stop();
      if (leaveRef.current === stop) leaveRef.current = null;
    };
  }, [client, roomId, options.updateInterval, options.typingTimeout]);

  useEffect(() => stream?.on(event => {
    if (event.type === "connected") {
      void sessionRef.current?.refresh().catch(error => onError.current?.(error));
    }
  }), [stream]);

  const others = useSyncExternalStore(
    (cb) => client.presence.subscribe(roomId, cb),
    () => client.presence.getPresence<T>(roomId),
    () => EMPTY_ARRAY as PresenceState<T>[],
  );
  const updateCursor = useCallback((cursor: CursorPosition | null) => {
    sessionRef.current?.updateCursor(cursor);
  }, []);
  const setTyping = useCallback((typing: boolean) => {
    sessionRef.current?.setTyping(typing);
  }, []);
  const updatePresenceData = useCallback((data: Partial<T>) => {
    sessionRef.current?.update(data);
  }, []);
  const leave = useCallback(() => {
    setSelfData(null);
    setRoom(null);
    leaveRef.current?.();
  }, []);

  return { others, self: selfData, count: others.length + (selfData ? 1 : 0),
    updateCursor, setTyping, updatePresence: updatePresenceData, leave, room };
}

// --- useDocumentRoom ---

/**
 * Hook for a document collaboration room.
 *
 * Thin wrapper around useRoom that auto-generates the room ID from
 * table + pk using the standard "table:pk" format.
 *
 * @example
 * ```tsx
 * function DocEditor({ table, pk }: { table: string; pk: string }) {
 *   const { others, updateCursor, setTyping } = useDocumentRoom(
 *     table,
 *     pk,
 *     { nodeId: "browser-1", name: "Alice" }
 *   );
 *   // ...
 * }
 * ```
 */
export function useDocumentRoom<T extends ParticipantData = ParticipantData>(
  table: string,
  pk: string,
  participant: {
    nodeId: string;
    name?: string;
    color?: string;
    avatar?: string;
  }
): UseRoomReturn<T> {
  return useRoom<T>(documentRoomId(table, pk), participant);
}

// --- useRoomList ---

/** Return type for useRoomList hook. */
export interface UseRoomListReturn {
  /** Available rooms. */
  rooms: RoomInfo[];
  /** True during initial or refresh fetch. */
  loading: boolean;
  /** Manually refresh the room list. */
  refresh: () => Promise<void>;
}

/**
 * Hook for listing available rooms.
 *
 * Fetches the room list on mount and provides a refresh function.
 *
 * @example
 * ```tsx
 * function RoomBrowser() {
 *   const { rooms, loading, refresh } = useRoomList("document");
 *   if (loading) return <div>Loading rooms...</div>;
 *   return (
 *     <div>
 *       {rooms.map(r => <div key={r.id}>{r.id} ({r.participant_count})</div>)}
 *       <button onClick={refresh}>Refresh</button>
 *     </div>
 *   );
 * }
 * ```
 */
export function useRoomList(type?: string): UseRoomListReturn {
  const { client } = useCRDTContext();
  const [rooms, setRooms] = useState<RoomInfo[]>([]);
  const [loading, setLoading] = useState(true);

  const roomClientRef = useRef<RoomClient | null>(null);
  if (!roomClientRef.current) {
    const config = extractBaseURL(client);
    if (config) {
      roomClientRef.current = new RoomClient(config);
    }
  }

  const roomClient = roomClientRef.current;

  const refresh = useCallback(async () => {
    if (!roomClient) return;
    setLoading(true);
    try {
      const list = await roomClient.listRooms(type);
      setRooms(list);
    } catch {
      // Silently handle errors — rooms stays at current value.
    } finally {
      setLoading(false);
    }
  }, [roomClient, type]);

  useEffect(() => {
    refresh();
  }, [refresh]);

  return { rooms, loading, refresh };
}

// --- useConflicts ---

/** Information about a detected merge conflict. */
export interface ConflictInfo {
  table: string;
  pk: string;
  field: string;
  localValue: unknown;
  remoteValue: unknown;
  resolvedValue: unknown;
  winnerNodeId: string;
  timestamp: number;
}

/**
 * Subscribe to CRDT merge conflict events.
 *
 * Registers an internal MergeHook plugin that captures conflicts
 * (where both local and remote state exist for a field) and exposes
 * them reactively. Optionally filter by table and/or primary key.
 *
 * @param table - Optional table name filter. If provided, only conflicts for this table are captured.
 * @param pk - Optional primary key filter. If provided (along with table), only conflicts for this document are captured.
 *
 * @example
 * ```tsx
 * function ConflictBanner() {
 *   const { conflicts, clearConflicts } = useConflicts();
 *   if (conflicts.length === 0) return null;
 *   return (
 *     <div>
 *       {conflicts.length} conflict(s) detected
 *       <button onClick={clearConflicts}>Dismiss</button>
 *     </div>
 *   );
 * }
 * ```
 */
export function useConflicts(
  table?: string,
  pk?: string
): {
  conflicts: ConflictInfo[];
  clearConflicts: () => void;
} {
  const { store } = useCRDTContext();
  const [conflicts, setConflicts] = useState<ConflictInfo[]>([]);
  const conflictsRef = useRef<ConflictInfo[]>([]);

  // Generate a stable plugin name based on the filter parameters.
  const pluginName = useRef(
    `__useConflicts_${table ?? "*"}_${pk ?? "*"}_${Math.random().toString(36).slice(2, 8)}`
  ).current;

  useEffect(() => {
    const plugin = {
      name: pluginName,
      afterMerge(ev: import("./plugin.js").MergeEvent): void {
        if (!ev.conflictDetected) return;

        // Apply filters.
        if (table && ev.table !== table) return;
        if (pk && ev.pk !== pk) return;

        const info: ConflictInfo = {
          table: ev.table,
          pk: ev.pk,
          field: ev.field,
          localValue: ev.local?.value,
          remoteValue: ev.remote?.value,
          resolvedValue: ev.result?.value,
          winnerNodeId: ev.winnerNodeId ?? "",
          timestamp: Date.now(),
        };

        conflictsRef.current = [...conflictsRef.current, info];
        setConflicts(conflictsRef.current);
      },
    };

    store.use(plugin);
    return () => {
      store.removePlugin(pluginName);
    };
  }, [store, table, pk, pluginName]);

  const clearConflicts = useCallback(() => {
    conflictsRef.current = [];
    setConflicts([]);
  }, []);

  return { conflicts, clearConflicts };
}

// --- Internal helpers ---

/**
 * Extract the base URL and headers from a CRDTClient instance
 * for constructing a RoomClient.
 *
 * This works by accessing the internal transport's baseURL property.
 * Falls back gracefully if the transport is a custom implementation.
 */
function extractBaseURL(
  client: CRDTClient
): RoomClientConfig | null {
  // Access the internal transport — this is intentionally coupled to the
  // HttpTransport implementation that stores baseURL as a protected field.
  const transport = (client as unknown as Record<string, unknown>)[
    "transport"
  ] as Record<string, unknown> | undefined;
  if (transport && typeof transport["baseURL"] === "string") {
    return {
      baseURL: transport["baseURL"] as string,
      headers: transport["headers"] as Record<string, string> | undefined,
      fetch: transport["fetchImpl"] as typeof fetch | undefined,
      auth: transport["auth"] as RoomClientConfig["auth"],
    };
  }
  return null;
}
