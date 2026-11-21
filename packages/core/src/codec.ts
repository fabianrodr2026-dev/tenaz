import { SerializationError } from "./errors.ts";

/**
 * The one place that decides how values become JSON for the database (design 3.11, pitfall 8).
 *
 * Plain JSON loses undefined, -0, NaN, infinities, dates and bigints, and PostgreSQL's jsonb
 * rejects strings with NUL characters or unpaired surrogates. Those values are written as tagged
 * objects `{ "$tz": kind, "v": data }` so they come back exactly as they went in. A user object that
 * has its own "$tz" key is wrapped in an "object" tag, so data never looks like a tag.
 *
 * Supported: undefined, null, booleans, numbers, bigints, strings, Dates, arrays and plain objects.
 * A class instance with toJSON() is stored as its toJSON() result. Anything else is refused.
 */
export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

const TAG = "$tz";

export function encode(value: unknown): Json {
  return encodeAt(value, "$", new Set());
}

/** The text to pass as a jsonb query parameter. */
export function encodeText(value: unknown): string {
  return JSON.stringify(encode(value));
}

export function decode(json: unknown): unknown {
  return decodeAt(json, "$");
}

function encodeAt(value: unknown, path: string, ancestors: Set<object>): Json {
  switch (typeof value) {
    case "undefined":
      return { [TAG]: "undefined" };
    case "boolean":
      return value;
    case "number":
      return encodeNumber(value);
    case "bigint":
      return { [TAG]: "bigint", v: value.toString() };
    case "string":
      return isStorableString(value) ? value : { [TAG]: "string", v: codeUnitsOf(value) };
    case "symbol":
    case "function":
      throw new SerializationError(path, `a ${typeof value} cannot be stored`);
    case "object":
      break;
  }

  if (value === null) return null;
  if (ancestors.has(value)) throw new SerializationError(path, "circular reference");

  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) throw new SerializationError(path, "Invalid Date");
    return { [TAG]: "date", v: value.toISOString() };
  }

  ancestors.add(value);
  try {
    if (Array.isArray(value)) {
      return Array.from(value as unknown[], (item, index) => encodeAt(item, `${path}[${index}]`, ancestors));
    }

    const proto: unknown = Object.getPrototypeOf(value);
    if (proto !== Object.prototype && proto !== null) {
      const toJSON = (value as { toJSON?: unknown }).toJSON;
      if (typeof toJSON === "function") {
        return encodeAt((toJSON as () => unknown).call(value), path, ancestors);
      }
      throw new SerializationError(
        path,
        `${describeInstance(value)} cannot be stored; use plain objects, arrays and primitives`,
      );
    }

    const entries = Object.entries(value).map(([key, item]) => {
      if (!isStorableString(key)) {
        throw new SerializationError(path, `the key ${JSON.stringify(key)} cannot be stored`);
      }
      return [key, encodeAt(item, `${path}.${key}`, ancestors)] as const;
    });
    const encoded = Object.fromEntries<Json>(entries);
    return Object.hasOwn(value, TAG) ? { [TAG]: "object", v: encoded } : encoded;
  } finally {
    ancestors.delete(value);
  }
}

function encodeNumber(value: number): Json {
  if (Number.isNaN(value)) return { [TAG]: "number", v: "NaN" };
  if (value === Number.POSITIVE_INFINITY) return { [TAG]: "number", v: "Infinity" };
  if (value === Number.NEGATIVE_INFINITY) return { [TAG]: "number", v: "-Infinity" };
  if (Object.is(value, -0)) return { [TAG]: "number", v: "-0" };
  return value;
}

function isStorableString(value: string): boolean {
  return value.isWellFormed() && !value.includes("\u0000");
}

function codeUnitsOf(value: string): number[] {
  const units = new Array<number>(value.length);
  for (let i = 0; i < value.length; i++) units[i] = value.charCodeAt(i);
  return units;
}

function fromCodeUnits(units: readonly number[]): string {
  let out = "";
  for (let i = 0; i < units.length; i += 8192) {
    out += String.fromCharCode(...units.slice(i, i + 8192));
  }
  return out;
}

function describeInstance(value: object): string {
  const name = (value.constructor as { name?: unknown } | undefined)?.name;
  return typeof name === "string" && name !== "" ? `a ${name}` : "an object with a custom prototype";
}

function decodeAt(json: unknown, path: string): unknown {
  if (json === null || typeof json !== "object") return json;
  if (Array.isArray(json)) return json.map((item: unknown, index) => decodeAt(item, `${path}[${index}]`));
  const record = json as Record<string, unknown>;
  return Object.hasOwn(record, TAG) ? decodeTagged(record, path) : decodeEntries(record, path);
}

function decodeEntries(record: Record<string, unknown>, path: string): Record<string, unknown> {
  return Object.fromEntries(Object.entries(record).map(([key, item]) => [key, decodeAt(item, `${path}.${key}`)]));
}

function decodeTagged(record: Record<string, unknown>, path: string): unknown {
  const tag = record[TAG];
  const data = record["v"];
  switch (tag) {
    case "undefined":
      return undefined;
    case "number":
      if (data === "NaN") return Number.NaN;
      if (data === "Infinity") return Number.POSITIVE_INFINITY;
      if (data === "-Infinity") return Number.NEGATIVE_INFINITY;
      if (data === "-0") return -0;
      break;
    case "bigint":
      if (typeof data === "string") return BigInt(data);
      break;
    case "date":
      if (typeof data === "string") return new Date(data);
      break;
    case "string":
      if (Array.isArray(data) && data.every((unit) => Number.isInteger(unit))) return fromCodeUnits(data as number[]);
      break;
    case "object":
      if (data !== null && typeof data === "object" && !Array.isArray(data)) {
        return decodeEntries(data as Record<string, unknown>, path);
      }
      break;
  }
  throw new SerializationError(path, `unknown or malformed tagged value ${JSON.stringify(tag) ?? "undefined"}`);
}
