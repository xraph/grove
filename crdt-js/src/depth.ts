/**
 * How deep a value can nest. Go refuses more, since it can store such a value
 * but not send it, and older servers send what they can. Mirrors Go depth.go.
 */

/** How many arrays and objects a value can nest in one another. */
const MAX_VALUE_DEPTH = 500;

/** How many parts a document path can have. */
const MAX_PATH_PARTS = 100;

export function tooDeep(value: unknown, levels = MAX_VALUE_DEPTH): boolean {
  if (typeof value !== "object" || value === null) return false;
  return levels === 0 || Object.values(value).some((v) => tooDeep(v, levels - 1));
}

/** The value, or null when it is nested too deep. */
export function shallowValue(value: unknown): unknown {
  return tooDeep(value) ? null : value;
}

export function tooManyParts(path: string): boolean {
  return path.split(".").length > MAX_PATH_PARTS;
}
