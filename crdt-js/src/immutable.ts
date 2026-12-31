/**
 * Shallow structural-sharing helpers for copy-on-write CRDT state.
 *
 * Every helper returns a NEW container and leaves the input untouched.
 * Untouched substructure is shared by reference, never cloned — that
 * sharing is what makes identity-keyed snapshot caching correct.
 */

/**
 * The record's own entry for a key. Peers pick the names of fields, nodes and
 * document paths, and `rec[key]` also finds what every object inherits, such
 * as "constructor". Build such records with `Object.fromEntries` or a computed
 * key: `rec[key] = value` loses an entry named "__proto__".
 */
export function ownEntry<T>(rec: Record<string, T> | undefined, key: string): T | undefined {
  return rec && Object.prototype.hasOwnProperty.call(rec, key) ? rec[key] : undefined;
}

/** Record with one key replaced. The other values are shared by reference. */
export function withEntry<T>(
  rec: Record<string, T>,
  key: string,
  value: T
): Record<string, T> {
  return { ...rec, [key]: value };
}

/** Array with one element appended. */
export function withAppended<T>(arr: readonly T[] | undefined, value: T): T[] {
  return arr ? [...arr, value] : [value];
}

/** Record with several keys set to `true`. Returns the input if `keys` is empty. */
export function withFlags(
  rec: Record<string, boolean>,
  keys: readonly string[]
): Record<string, boolean> {
  if (keys.length === 0) return rec;
  const out = { ...rec };
  for (const k of keys) out[k] = true;
  return out;
}
