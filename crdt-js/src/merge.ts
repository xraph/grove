/**
 * Client-side CRDT merge functions.
 *
 * Port of grove/crdt/register.go, counter.go, set.go, and merge.go.
 * These functions are used to merge remote changes into local state.
 */

import type {
  HLC,
  ChangeRecord,
  FieldState,
  PNCounterState,
  ORSetState,
  ORSetTag,
  RGAListState,
  RGANode,
  DocumentCRDTState,
} from "./types.js";
import { compareUTF8 } from "./utf8.js";
export { compareUTF8 } from "./utf8.js";
import { HLC_ZERO, hlcAfter, hlcCompare, hlcIsZero, hlcString } from "./hlc.js";
import { shallowValue, tooDeep, tooManyParts } from "./depth.js";
import { mergeText, newTextState, applyTextOpTo, textValue, usableText } from "./text.js";
import { ownEntry, withEntry, withAppended, withFlags } from "./immutable.js";

// --- LWW Register ---

/** LWW register value for merging. */
export interface LWWValue {
  value: unknown;
  hlc: HLC;
  nodeID: string;
}

/**
 * Merge two LWW values. Higher HLC wins.
 * Port of MergeLWW() from register.go.
 */
export function mergeLWW(
  local: LWWValue | null,
  remote: LWWValue | null
): LWWValue {
  if (local == null) return remote!;
  if (remote == null) return local;

  if (hlcAfter(remote.hlc, local.hlc)) {
    return remote;
  }
  return local;
}

// --- PN-Counter ---

/** Create an empty PN-Counter state. */
export function newPNCounterState(): PNCounterState {
  return { inc: {}, dec: {} };
}

/**
 * Merge two PN-Counter states by taking max per node.
 * Port of MergeCounter() from counter.go.
 */
export function mergeCounter(
  local: PNCounterState | null,
  remote: PNCounterState | null
): PNCounterState {
  if (local == null) return remote!;
  if (remote == null) return local;

  return { inc: maxPerNode(local.inc, remote.inc), dec: maxPerNode(local.dec, remote.dec) };
}

function maxPerNode(a: Record<string, number>, b: Record<string, number>): Record<string, number> {
  const max = new Map(Object.entries(a));
  for (const [node, v] of Object.entries(b)) {
    const known = max.get(node);
    if (known === undefined || v > known) max.set(node, v);
  }
  return Object.fromEntries(max);
}

/**
 * Get the resolved value of a PN-Counter.
 * Value = sum(increments) - sum(decrements).
 * Port of PNCounterState.Value() from counter.go.
 */
export function counterValue(state: PNCounterState): number {
  let inc = 0;
  let dec = 0;
  for (const v of Object.values(state.inc)) inc += v;
  for (const v of Object.values(state.dec)) dec += v;
  return inc - dec;
}

// --- OR-Set ---

/**
 * The key an OR-Set element is stored under: the bytes Go's json.Marshal
 * produces for the same value, so a remove matches an element whichever
 * side added it. Object fields are sorted, and <, >, &, U+2028 and U+2029
 * are escaped, which JSON.stringify does not do.
 */
export function setElementKey(elem: unknown): string {
  return goMarshal(elem);
}

function goMarshal(v: unknown): string {
  if (v === null || v === undefined || typeof v === "function" || typeof v === "symbol") {
    return "null";
  }
  if (typeof (v as { toJSON?: unknown }).toJSON === "function") {
    return goMarshal((v as { toJSON: () => unknown }).toJSON());
  }
  if (Array.isArray(v)) {
    return "[" + v.map(goMarshal).join(",") + "]";
  }
  if (typeof v === "object") {
    const obj = v as Record<string, unknown>;
    const keys = Object.keys(obj)
      .filter((k) => obj[k] !== undefined && typeof obj[k] !== "function")
      .sort(compareUTF8);
    return "{" + keys.map((k) => goEscape(JSON.stringify(k)) + ":" + goMarshal(obj[k])).join(",") + "}";
  }
  return goEscape(JSON.stringify(v));
}

function goEscape(json: string): string {
  return json.replace(/[<>&\u2028\u2029]/g, (ch) =>
    "\\u" + ch.charCodeAt(0).toString(16).padStart(4, "0"));
}

const canonicalCache = new WeakMap<ORSetState, ORSetState>();

/**
 * The state with every element key in setElementKey form. States written
 * before keys were canonical can hold an element under its JSON.stringify
 * key (such as "a<b", or an object with unsorted fields); left alone, it
 * would show up twice next to its canonical twin and a remove could miss
 * it. Removed markers are copied to the new key so a removed element stays
 * removed. Returns the same object when nothing needs re-keying. Mirrors
 * Go canonicalORSet.
 */
export function canonicalSetState(state: ORSetState): ORSetState {
  const hit = canonicalCache.get(state);
  if (hit) return hit;

  let rekey: Map<string, string> | null = null;
  for (const key of Object.keys(state.entries)) {
    if (!MAY_NEED_REKEY.test(key)) continue;
    let canon: string;
    try {
      canon = setElementKey(JSON.parse(key));
    } catch {
      continue;
    }
    if (canon !== key) (rekey ??= new Map()).set(key, canon);
  }
  if (!rekey) {
    canonicalCache.set(state, state);
    return state;
  }

  const entries = unionTags(
    Object.entries(state.entries).map(([key, tags]) => [rekey.get(key) ?? key, tags]));
  const removed: Record<string, boolean> = { ...state.removed };
  for (const [old, canon] of rekey) {
    for (const t of state.entries[old]) {
      if (state.removed[removedKey(old, t)]) removed[removedKey(canon, t)] = true;
    }
  }
  const out = { entries, removed };
  canonicalCache.set(state, out);
  canonicalCache.set(out, out);
  return out;
}

// setElementKey output never holds a raw <, > or &, U+2028 or U+2029, and
// only objects can have their fields out of order.
const MAY_NEED_REKEY = new RegExp("[<>&{" + String.fromCharCode(0x2028, 0x2029) + "]");

/**
 * Compute the deterministic tag key matching Go's tagKey() from set.go.
 * Format: "nodeID:HLC{ts:<ts> c:<c> node:<node>}"
 */
export function tagKey(tag: ORSetTag): string {
  return tag.node + ":" + hlcString(tag.hlc);
}

/**
 * Element-scoped removal key (matches Go's removedKey). Tags are per-ADD,
 * not per-(element, add) — a multi-element add shares one tag — so
 * removals keyed by tag alone would leak across elements added together.
 */
export function removedKey(elem: string, tag: ORSetTag): string {
  return elem + "|" + tagKey(tag);
}

/** Removal check honoring both element-scoped and legacy tag-only keys. */
export function tagRemoved(
  removed: Record<string, boolean>,
  elem: string,
  tag: ORSetTag
): boolean {
  return Boolean(removed[removedKey(elem, tag)] || removed[tagKey(tag)]);
}

/** Create an empty OR-Set state. */
export function newORSetState(): ORSetState {
  return { entries: {}, removed: {} };
}

/**
 * Merge two OR-Set states (union of entries, union of removed).
 * Port of MergeSet() from set.go.
 */
export function mergeSet(
  local: ORSetState | null,
  remote: ORSetState | null
): ORSetState {
  if (local == null) return canonicalSetState(remote!);
  if (remote == null) return canonicalSetState(local);
  local = canonicalSetState(local);
  remote = canonicalSetState(remote);

  return {
    entries: unionTags([...Object.entries(local.entries), ...Object.entries(remote.entries)]),
    removed: Object.fromEntries(
      [...Object.entries(local.removed), ...Object.entries(remote.removed)].filter(([, v]) => v)),
  };
}

/** Every element with all the tags listed for it, each tag once. */
function unionTags(lists: [string, ORSetTag[]][]): Record<string, ORSetTag[]> {
  const byElem = new Map<string, ORSetTag[]>();
  for (const [elem, tags] of lists) byElem.set(elem, [...(byElem.get(elem) ?? []), ...tags]);
  return Object.fromEntries([...byElem].map(([elem, tags]) => [elem, deduplicateTags(tags)]));
}

/**
 * Get the effective elements of an OR-Set (those with at least one
 * non-removed tag).
 * Port of ORSetState.Elements() from set.go.
 */
export function setElements(state: ORSetState): unknown[] {
  state = canonicalSetState(state);
  const result: unknown[] = [];
  const keys = Object.keys(state.entries).sort(compareUTF8);

  for (const key of keys) {
    const tags = state.entries[key];
    if (hasActiveTags(key, tags, state.removed)) {
      try {
        result.push(JSON.parse(key));
      } catch {
        result.push(key);
      }
    }
  }

  return result;
}

/** Check if any tag is not in the removed set. */
function hasActiveTags(
  elem: string,
  tags: ORSetTag[],
  removed: Record<string, boolean>
): boolean {
  for (const tag of tags) {
    if (!tagRemoved(removed, elem, tag)) {
      return true;
    }
  }
  return false;
}

/** Deduplicate tags by their key. */
function deduplicateTags(tags: ORSetTag[]): ORSetTag[] {
  const seen = new Set<string>();
  const result: ORSetTag[] = [];
  for (const t of tags) {
    const k = tagKey(t);
    if (!seen.has(k)) {
      seen.add(k);
      result.push(t);
    }
  }
  return result;
}

// --- RGA List ---

/**
 * Compute a deterministic string key for an HLC (used as node map key).
 * MUST match Go's rgaNodeKey (HLC.String()) so state carried across
 * engines keys identically.
 */
function hlcKey(hlc: HLC): string {
  return hlcString(hlc);
}

/** Create an empty RGA list state. */
export function newRGAListState(): RGAListState {
  return { nodes: {} };
}

/**
 * The node a delete leaves when its insert has not arrived yet: it knows the
 * element's id and nothing else, so it sits at the head with no value until
 * the insert brings the real position. Mirrors Go rgaPlaceholder.
 */
function placeholderNode(id: HLC): RGANode {
  return { id, node_id: id.node, parent_id: { ts: 0, c: 0, node: "" }, value: null, tombstone: true };
}

function isPlaceholder(n: RGANode): boolean {
  return n.tombstone === true && hlcIsZero(n.parent_id) && (n.value === null || n.value === undefined);
}

/**
 * Merge two copies of one node. A tombstone on either side wins, and a node
 * that only a delete has named so far takes its position and value from the
 * side that has the insert. Returns `existing` itself when nothing changes.
 * Mirrors Go MergeList.
 */
function mergeNode(existing: RGANode | undefined, incoming: RGANode): RGANode {
  if (!existing) return { ...incoming };
  const known = isPlaceholder(existing)
    ? existing.node_id === existing.id.node && isPlaceholder(incoming)
    : existing.tombstone || !incoming.tombstone;
  if (known) return existing;
  const merged: RGANode = { ...(isPlaceholder(existing) && !isPlaceholder(incoming) ? incoming : existing) };
  if (existing.tombstone || incoming.tombstone) merged.tombstone = true;
  // Older versions named the deleting node here; settle on one name.
  if (isPlaceholder(merged)) merged.node_id = merged.id.node;
  return merged;
}

/**
 * The nodes of a stored list, each with its key. Go never sends a null node,
 * a node with no id or the zero one (the head's own, so nothing could delete
 * it or follow it) or a null nodes map, but older servers do. A plugin may also
 * store a node as something else. Mirrors Go RGAListState.UnmarshalJSON.
 */
export function listEntries(state: RGAListState | undefined): [string, RGANode][] {
  return Object.entries(state?.nodes ?? {}).filter(([, node]) => isUsable(node));
}

/** The node of a stored list under one key, if listEntries has it. */
export function listNode(state: RGAListState | undefined, key: string): RGANode | undefined {
  const node = state?.nodes?.[key];
  return isUsable(node) ? node : undefined;
}

function isUsable(node: RGANode | null | undefined): boolean {
  return !!node?.id && !hlcIsZero(node.id);
}

/**
 * The nodes a list op adds, or null for an op that Go's ApplyChange answers
 * with an error: one that would create a node with the zero id, which is also
 * the id of the list head, or a node that is its own parent, or a move whose
 * new node would take the id it deletes. Mirrors Go listOpState.
 */
export function listOpNodes(change: ChangeRecord): RGANode[] | null {
  const op = change.list_op;
  const target = op?.node_id && !hlcIsZero(op.node_id) ? op.node_id : null;
  if (op?.op === "delete") return target && [placeholderNode(target)];
  if (op?.op !== "insert" && !(op?.op === "move" && target)) return null;

  // A move deletes the old node and inserts the value again under the new
  // parent, with the op's HLC as the new id. Go always sends an insert's
  // node_id, zero when the op's own clock is the id.
  const id = (op.op === "insert" && target) || change.hlc;
  const parent = op.parent_id ?? HLC_ZERO;
  if (hlcIsZero(id) || hlcKey(id) === hlcKey(parent)) return null;
  if (op.op === "move" && hlcKey(id) === hlcKey(target!)) return null;
  const node: RGANode = { id, node_id: change.node_id, parent_id: parent, value: op.value };
  return op.op === "move" ? [placeholderNode(target!), node] : [node];
}

/**
 * Merge two RGA list states node by node: the union of both, where a delete
 * on either side wins. The order the sides arrive in does not matter.
 */
export function mergeListState(
  local: RGAListState | undefined,
  remote: RGAListState | undefined
): RGAListState {
  if (!local) return remote ?? newRGAListState();
  if (!remote) return local;

  // A Map, because a stored key may be a name that every object inherits.
  const merged = new Map<string, RGANode>();
  for (const [key, node] of listEntries(local)) merged.set(key, { ...node });
  for (const [key, node] of listEntries(remote)) merged.set(key, mergeNode(merged.get(key), node));
  return { nodes: Object.fromEntries(merged) };
}

/**
 * Ordered live nodes of an RGA list, tombstones skipped. A node that cannot be
 * reached from the head, because its parent has not arrived or because it is
 * its own ancestor, is left out. Mirrors Go sortedNodes.
 *
 * Uses an explicit stack rather than recursion: sequential appends build a
 * LINEAR parent chain, so recursion depth equals list length and overflows
 * the stack in the low thousands.
 */
function walkList(state: RGAListState): RGANode[] {
  const entries = listEntries(state);
  if (entries.length === 0) return [];

  // Build children map: parent key → children, each with its own key.
  const childrenMap = new Map<string, [string, RGANode][]>();
  for (const entry of entries) {
    const pk = hlcKey(entry[1].parent_id);
    let children = childrenMap.get(pk);
    if (!children) {
      children = [];
      childrenMap.set(pk, children);
    }
    children.push(entry);
  }

  // Sort each sibling group by HLC descending (RGA insert-right semantics).
  // Only a malformed state has two nodes with one id, and those go by key.
  for (const children of childrenMap.values()) {
    children.sort(([ka, a], [kb, b]) => hlcCompare(b.id, a.id) || compareUTF8(ka, kb));
  }

  const out: RGANode[] = [];
  const stack: RGANode[] = [];
  // Each group of siblings is taken out as it is entered, so a stored node
  // that is its own ancestor cannot send the walk round again.
  const enter = (parent: HLC): void => {
    const pk = hlcKey(parent);
    const children = childrenMap.get(pk);
    if (!children) return;
    childrenMap.delete(pk);
    // Push reversed so the first sibling pops first.
    for (let i = children.length - 1; i >= 0; i--) stack.push(children[i][1]);
  };
  enter(HLC_ZERO);
  while (stack.length > 0) {
    const node = stack.pop()!;
    if (!node.tombstone) out.push(node);
    enter(node.id);
  }

  return out;
}

/**
 * Resolve an RGA list to an ordered array of live (non-tombstoned) values.
 */
export function listElements(state: RGAListState): unknown[] {
  return walkList(state).map((n) => n.value);
}

/**
 * Return the ordered node IDs (HLCs) for live elements in an RGA list.
 * Order matches listElements().
 */
export function listNodeIds(state: RGAListState): HLC[] {
  return walkList(state).map((n) => n.id);
}

// --- Nested Document CRDT ---

/** Create an empty document CRDT state. */
export function newDocumentCRDTState(): DocumentCRDTState {
  return { fields: {} };
}

/** Whether a delete of one of the path's ancestors is newer than the clock. */
function deletedAbove(deleted: Record<string, HLC>, path: string, clock: HLC): boolean {
  for (let i = path.lastIndexOf("."); i >= 0; i = i === 0 ? -1 : path.lastIndexOf(".", i - 1)) {
    const at = ownEntry(deleted, path.slice(0, i));
    if (at && hlcAfter(at, clock)) return true;
  }
  return false;
}

/**
 * The latest delete of each path, without the ones that a whole-document
 * replacement or a newer delete of an ancestor already covers. Undefined
 * when none are left. Mirrors Go mergeDeletes.
 */
function mergeDeletes(
  reset: HLC | undefined,
  a: Record<string, HLC> | undefined,
  b: Record<string, HLC> | undefined
): Record<string, HLC> | undefined {
  if (!a && !b) return undefined;
  const byPath = new Map(Object.entries(a ?? {}));
  for (const [path, at] of Object.entries(b ?? {})) {
    const known = byPath.get(path);
    if (!known || hlcAfter(at, known)) byPath.set(path, at);
  }
  const latest = Object.fromEntries(byPath);
  const kept = [...byPath].filter(([path, at]) =>
    (!reset || hlcAfter(at, reset)) && !deletedAbove(latest, path, at));
  return kept.length > 0 ? Object.fromEntries(kept) : undefined;
}

/**
 * Whether a state at the path is older than a whole-document replacement or
 * a delete that covers it. Mirrors Go DocumentCRDTState.discards.
 */
function discards(doc: DocumentCRDTState, path: string, field: FieldState): boolean {
  if (doc.reset_hlc && hlcAfter(doc.reset_hlc, field.hlc)) return true;
  if (!doc.deleted) return false;
  const at = ownEntry(doc.deleted, path);
  return (at !== undefined && hlcAfter(at, field.hlc)) || deletedAbove(doc.deleted, path, field.hlc);
}

/**
 * Merge two nested document CRDT states by merging each field using
 * the same mergeFieldState logic (recursive for nested documents). States
 * older than a whole-document replacement or a path delete on either side
 * are discarded.
 */
export function mergeDocumentState(
  local: DocumentCRDTState | undefined,
  remote: DocumentCRDTState | undefined
): DocumentCRDTState {
  if (!local) return remote ?? newDocumentCRDTState();
  if (!remote) return local;

  const merged = newDocumentCRDTState();
  const reset = !local.reset_hlc
    ? remote.reset_hlc
    : remote.reset_hlc && hlcAfter(remote.reset_hlc, local.reset_hlc)
      ? remote.reset_hlc
      : local.reset_hlc;
  if (reset) merged.reset_hlc = reset;
  const deleted = mergeDeletes(reset, local.deleted, remote.deleted);
  if (deleted) merged.deleted = deleted;

  // A Map, so that a path named like an object member ("constructor",
  // "__proto__") is a path like any other.
  const fields = new Map<string, FieldState>();

  // Copy local fields.
  for (const [key, field] of Object.entries(local.fields)) {
    if (discards(merged, key, field)) continue;
    fields.set(key, { ...field });
  }

  // Merge remote fields.
  for (const [key, remoteField] of Object.entries(remote.fields)) {
    if (discards(merged, key, remoteField)) continue;
    const existing = fields.get(key);
    if (!existing) {
      fields.set(key, { ...remoteField });
    } else {
      // For nested docs and lists, merge the sub-state.
      if (existing.type === "list" && remoteField.type === "list") {
        fields.set(key, {
          ...existing,
          hlc: hlcAfter(remoteField.hlc, existing.hlc) ? remoteField.hlc : existing.hlc,
          list_state: mergeListState(existing.list_state, remoteField.list_state),
        });
      } else if (existing.type === "document" && remoteField.type === "document") {
        fields.set(key, {
          ...existing,
          hlc: hlcAfter(remoteField.hlc, existing.hlc) ? remoteField.hlc : existing.hlc,
          doc_state: mergeDocumentState(existing.doc_state, remoteField.doc_state),
        });
      } else {
        // Different types or scalar types — higher HLC wins.
        if (hlcAfter(remoteField.hlc, existing.hlc)) {
          fields.set(key, { ...remoteField });
        }
      }
    }
  }

  merged.fields = Object.fromEntries(fields);
  return merged;
}

/**
 * Resolve a nested document CRDT state to a plain object.
 * Recursively resolves nested documents and lists.
 */
export function documentResolve(state: DocumentCRDTState): Record<string, unknown> {
  return resolveFields(state.fields);
}

/** The visible value of each field, by field name. */
export function resolveFields(fields: Record<string, FieldState>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(fields).map(([name, fs]) => [name, resolveField(fs)]));
}

function resolveField(field: FieldState): unknown {
  switch (field.type) {
    case "counter":
      return field.counter_state ? counterValue(field.counter_state) : 0;
    case "set":
      return field.set_state ? setElements(field.set_state) : [];
    case "list":
      return field.list_state ? listElements(field.list_state) : [];
    case "document":
      return field.doc_state ? documentResolve(field.doc_state) : {};
    case "text":
      return field.text_state ? textValue(field.text_state) : "";
    default:
      return field.value;
  }
}

// --- Field-Level Merge ---

/**
 * Whether a field is a document that holds nothing but path deletes. A device
 * can record those before it knows what type the field has, so a local field
 * like this gives way to one of another type. A state another device sends
 * does prove its type, so it gets no such exception.
 */
export function onlyPathDeletes(fs: FieldState): boolean {
  return fs.type === "document" && !fs.doc_state?.reset_hlc &&
    Object.keys(fs.doc_state?.fields ?? {}).length === 0;
}

/**
 * How many documents can be nested in one another. Editing paths never makes
 * even one nested document, but a peer can send thousands, and reading those
 * runs out of stack. Mirrors Go's maxDocumentDepth.
 */
const MAX_DOCUMENT_DEPTH = 32;

const FIELD_TYPES = new Set<unknown>(["lww", "counter", "set", "list", "document", "text", "", undefined]);

/**
 * The field without what is damaged in its state, and with whatever the state
 * should hold and does not. Go never sends a null or missing map, an element
 * without tags or whose key is not JSON, a null field, one of an unknown type,
 * documents nested too deep, or a list node or text fragment under another key
 * than its own id's, but older servers do. It sends a value nested too deep as
 * null, and leaves out a set element like that and a path with too many parts.
 * A null in a list or a text stays, as listEntries and textEntries skip it. Mirrors
 * Go's UnmarshalJSON of these states. Returns the field itself when it is
 * usable.
 */
export function usableState(fs: FieldState, depth = 1): FieldState {
  const { counter_state: counter, set_state: set, list_state: list, text_state: text, doc_state: doc } = fs;
  let usable = fs;
  if (tooDeep(fs.value)) {
    // With a state of its own, the field's value is only a copy.
    const { value: _, ...rest } = fs;
    usable = fs.type === "lww" ? { ...rest, value: null } : rest;
  }
  if (list) {
    const list_state = usableList(list);
    if (list_state !== list) usable = { ...usable, list_state };
  }
  if (text) {
    const text_state = usableText(text);
    if (text_state !== text) usable = { ...usable, text_state };
  }
  if (counter && !(counter.inc && counter.dec)) {
    usable = { ...usable, counter_state: { inc: counter.inc ?? {}, dec: counter.dec ?? {} } };
  }
  const isEntry = ([key, tags]: [string, ORSetTag[]]): boolean => tags?.length > 0 && isElement(key);
  if (set && !(set.entries && set.removed && Object.entries(set.entries).every(isEntry))) {
    const entries = Object.entries(set.entries ?? {}).filter(isEntry);
    usable = { ...usable, set_state: { entries: Object.fromEntries(entries), removed: set.removed ?? {} } };
  }
  if (doc) {
    const known = Object.entries(doc.fields ?? {});
    const isField = ([path, f]: [string, FieldState]): boolean =>
      f && !tooManyParts(path) && FIELD_TYPES.has(f.type) && !(f.doc_state && depth === MAX_DOCUMENT_DEPTH);
    const fields = known.filter(isField).map(([path, f]): [string, FieldState] => [path, usableState(f, depth + 1)]);
    if (!doc.fields || fields.length < known.length || fields.some(([, f], i) => f !== known[i][1])) {
      usable = { ...usable, doc_state: { ...doc, fields: Object.fromEntries(fields) } };
    }
  }
  return usable;
}

/** Whether a set key holds a value: it is JSON, and not nested too deep. */
function isElement(key: string): boolean {
  try {
    return !tooDeep(JSON.parse(key));
  } catch {
    return false;
  }
}

/**
 * The list without values nested too deep, and with every node under the key
 * of its own id, where edits look for it. Nodes with one id merge as two copies of it do. The first versions of
 * this package also stored nodes under another form of the key. Returns the
 * state itself when nothing has to move, and leaves alone what is no node.
 */
function usableList(list: RGAListState): RGAListState {
  const deep = listEntries(list).filter(([, node]) => tooDeep(node.value));
  if (deep.length > 0) {
    const shallow = deep.map(([key, node]): [string, RGANode] => [key, { ...node, value: null }]);
    list = { nodes: Object.fromEntries([...Object.entries(list.nodes), ...shallow]) };
  }
  const misplaced = listEntries(list).filter(([key, node]) => key !== hlcKey(node.id));
  if (misplaced.length === 0) return list;
  const nodes = new Map(Object.entries(list.nodes));
  for (const [key] of misplaced) nodes.delete(key);
  for (const [, node] of misplaced.sort(([a], [b]) => compareUTF8(a, b))) {
    const key = hlcKey(node.id);
    const known = nodes.get(key);
    nodes.set(key, mergeNode(isUsable(known) ? known : undefined, node));
  }
  return { nodes: Object.fromEntries(nodes) };
}

/**
 * Merge two full FieldStates of the same type (state-based propagation).
 * Mirrors Go MergeEngine.MergeField.
 */
export function mergeFullFieldState(
  local: FieldState | null,
  remote: FieldState
): FieldState {
  if (!local) return remote;
  if (local.type !== remote.type && onlyPathDeletes(local)) return remote;
  const newerMeta = hlcAfter(remote.hlc, local.hlc)
    ? { hlc: remote.hlc, node_id: remote.node_id }
    : { hlc: local.hlc, node_id: local.node_id };

  switch (remote.type) {
    case "lww":
      return hlcAfter(remote.hlc, local.hlc) ? { ...remote } : { ...local };
    case "counter":
      return {
        type: "counter",
        ...newerMeta,
        counter_state: mergeCounter(
          local.counter_state ?? newPNCounterState(),
          remote.counter_state ?? newPNCounterState()
        ),
      };
    case "set":
      return {
        type: "set",
        ...newerMeta,
        set_state: mergeSet(
          local.set_state ?? newORSetState(),
          remote.set_state ?? newORSetState()
        ),
      };
    case "list":
      return {
        type: "list",
        ...newerMeta,
        list_state: mergeListState(local.list_state, remote.list_state),
      };
    case "document":
      return {
        type: "document",
        ...newerMeta,
        doc_state: mergeDocumentState(local.doc_state, remote.doc_state),
      };
    case "text":
      return {
        type: "text",
        ...newerMeta,
        text_state: mergeText(local.text_state ?? newTextState(), remote.text_state ?? newTextState()),
      };
    default:
      return hlcAfter(remote.hlc, local.hlc) ? { ...remote } : { ...local };
  }
}

/**
 * The HLC/node pair of whichever of local state or the incoming change is
 * newer, used to stamp a field after applying an op. Mirrors Go pickNewer:
 * a redelivered older op must not regress the field clock.
 */
function pickNewer(
  local: FieldState | null,
  change: ChangeRecord
): { hlc: HLC; node_id: string } {
  if (local && hlcAfter(local.hlc, change.hlc)) {
    return { hlc: local.hlc, node_id: local.node_id };
  }
  return { hlc: change.hlc, node_id: change.node_id };
}

/**
 * Merge a ChangeRecord into existing FieldState.
 * Dispatches to the correct merge function based on CRDTType.
 * Mirrors Go crdt.ApplyChange, except that a list op Go refuses with an error
 * leaves the field as it was, and gives an empty list when there was none.
 */
export function mergeFieldState(
  local: FieldState | null,
  change: ChangeRecord
): FieldState {
  // Full-state carrier: pure state-based merge.
  if (change.state) {
    return mergeFullFieldState(local, usableState(change.state));
  }
  if (local && local.type !== change.crdt_type) {
    if (onlyPathDeletes(local)) local = null;
    else if (change.crdt_type === "document" && change.tombstone) return local;
  }

  switch (change.crdt_type) {
    case "lww": {
      const localLWW: LWWValue | null = local
        ? { value: local.value, hlc: local.hlc, nodeID: local.node_id }
        : null;
      const remoteLWW: LWWValue = {
        value: shallowValue(change.value),
        hlc: change.hlc,
        nodeID: change.node_id,
      };
      const winner = mergeLWW(localLWW, remoteLWW);
      return {
        type: "lww",
        hlc: winner.hlc,
        node_id: winner.nodeID,
        value: winner.value,
      };
    }

    case "counter": {
      let localCounter = local?.counter_state ?? newPNCounterState();
      // The delta is the sending node's CUMULATIVE totals (a snapshot),
      // merged max-per-node — idempotent under redelivery. Matches Go
      // ApplyChange; the store emits cumulative totals accordingly.
      if (change.counter_delta) {
        localCounter = mergeCounter(localCounter, {
          inc: { [change.node_id]: change.counter_delta.inc },
          dec: { [change.node_id]: change.counter_delta.dec },
        });
      }
      return {
        type: "counter",
        ...pickNewer(local, change),
        counter_state: localCounter,
      };
    }

    case "set": {
      const localSet = canonicalSetState(local?.set_state ?? newORSetState());
      let entries = localSet.entries;
      let removed = localSet.removed;

      if (change.set_op) {
        const op = change.set_op;
        if (op.op === "add") {
          const newTag: ORSetTag = { node: change.node_id, hlc: change.hlc };
          for (const elem of op.elements) {
            const key = setElementKey(elem);
            entries = withEntry(entries, key, withAppended(entries[key], newTag));
          }
        } else if (op.op === "remove") {
          const keys: string[] = [];
          if (op.tags != null) {
            // Exact observed-remove: the op names the tags it saw, scoped
            // to the elements it removes.
            for (const elem of op.elements) {
              const key = setElementKey(elem);
              for (const t of op.tags) keys.push(removedKey(key, t));
            }
          } else {
            // Legacy remove: only tags older than the remove's HLC —
            // concurrent-or-newer adds survive (add-wins). Matches Go.
            for (const elem of op.elements) {
              const key = setElementKey(elem);
              for (const t of entries[key] ?? []) {
                if (hlcAfter(change.hlc, t.hlc)) keys.push(removedKey(key, t));
              }
            }
          }
          removed = withFlags(removed, keys);
        }
      }

      return {
        type: "set",
        ...pickNewer(local, change),
        set_state: entries === localSet.entries && removed === localSet.removed
          ? localSet
          : { entries, removed },
      };
    }

    case "list": {
      const added = listOpNodes(change);
      if (!added) {
        return local ??
          { type: "list", hlc: change.hlc, node_id: change.node_id, list_state: newRGAListState() };
      }
      const localList = local?.list_state?.nodes ? local.list_state : newRGAListState();
      let nodes = localList.nodes;
      for (const node of added) {
        const key = hlcKey(node.id);
        const next = mergeNode(listNode({ nodes }, key), node);
        if (next !== nodes[key]) nodes = withEntry(nodes, key, next);
      }

      return {
        type: "list",
        ...pickNewer(local, change),
        list_state: nodes === localList.nodes ? localList : { nodes },
      };
    }

    case "document": {
      const localDoc = local?.doc_state ?? newDocumentCRDTState();
      // Document changes carry {path, value} in the record value (the
      // path is INSIDE the nested document; change.field is the column).
      const payload = change.value as { path?: string; value?: unknown } | undefined;
      const path = payload?.path;
      if (path) {
        // A path write or a path delete is a one-entry document state, merged
        // like any other (matches Go applyDocumentChange).
        const remoteDoc: DocumentCRDTState = change.tombstone
          ? { fields: {}, deleted: { [path]: change.hlc } }
          : {
              fields: {
                [path]: { type: "lww", hlc: change.hlc, node_id: change.node_id, value: payload?.value },
              },
            };
        return {
          type: "document",
          ...pickNewer(local, change),
          doc_state: mergeDocumentState(localDoc, remoteDoc),
        };
      }
      return {
        type: "document",
        ...pickNewer(local, change),
        doc_state: localDoc,
      };
    }

    case "text": {
      const localText = local?.text_state ?? newTextState();
      const nextText = change.text_op
        ? applyTextOpTo(localText, change.text_op, change.node_id, change.hlc)
        : localText;
      return {
        type: "text",
        ...pickNewer(local, change),
        text_state: nextText,
      };
    }

    default:
      // Unknown type — treat as LWW fallback.
      return {
        type: change.crdt_type,
        hlc: change.hlc,
        node_id: change.node_id,
        value: change.value,
      };
  }
}
