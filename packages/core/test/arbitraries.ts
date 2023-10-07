import fc from "fast-check";
import { inspect, isDeepStrictEqual } from "node:util";

/**
 * Exact equality for round-trip checks. Unlike toStrictEqual it does not read `.constructor`,
 * which is ordinary data when an object has its own "constructor" key.
 */
export function assertSameValue(actual: unknown, expected: unknown): void {
  if (!isDeepStrictEqual(actual, expected)) {
    throw new Error(`Values differ:\n  actual:   ${inspect(actual, { depth: 8 })}\n  expected: ${inspect(expected, { depth: 8 })}`);
  }
}

/** Single UTF-16 code units, weighted towards the ones that break naive JSON storage. */
const codeUnit = fc.oneof(
  { weight: 6, arbitrary: fc.string({ unit: "binary", minLength: 1, maxLength: 1 }) },
  { weight: 2, arbitrary: fc.integer({ min: 0, max: 0xffff }).map((c) => String.fromCharCode(c)) },
  { weight: 2, arbitrary: fc.constantFrom("\u0000", "\ud800", "\udfff", "$", "\\", '"') },
);

const text = fc.string({ unit: codeUnit, maxLength: 12 });

/** Object keys: well-formed and free of NUL, including the codec's tag and __proto__. */
const key = fc.oneof(
  { weight: 8, arbitrary: fc.string({ maxLength: 8 }) },
  { weight: 1, arbitrary: fc.constantFrom("$tz", "v", "__proto__", "constructor") },
);

/** Every value the codec promises to round-trip exactly. */
export const storableValue: fc.Arbitrary<unknown> = fc.letrec((tie) => ({
  value: fc.oneof(
    { depthSize: "small", withCrossShrink: true },
    fc.constant(undefined),
    fc.constant(null),
    fc.boolean(),
    fc.double(),
    fc.integer(),
    fc.bigInt(),
    text,
    fc.date({ noInvalidDate: true }),
    fc.array(tie("value"), { maxLength: 5 }),
    fc.dictionary(key, tie("value"), { maxKeys: 5, noNullPrototype: true }),
  ),
})).value;
