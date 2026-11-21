import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { decode, encode, encodeText, SerializationError, serializeError } from "../../src/index.ts";
import { assertSameValue, storableValue } from "../arbitraries.ts";

const roundTrip = (value: unknown): unknown => decode(JSON.parse(encodeText(value)));

describe("encode and decode", () => {
  it("round-trip every supported value exactly", () => {
    fc.assert(
      fc.property(storableValue, (value) => {
        assertSameValue(roundTrip(value), value);
      }),
      { numRuns: 500 },
    );
  });

  it("never produce text that PostgreSQL jsonb rejects", () => {
    fc.assert(
      fc.property(storableValue, (value) => {
        const text = encodeText(value);
        expect(text).not.toContain("\\u0000");
        expect(text.isWellFormed()).toBe(true);
        expect(text).not.toMatch(/\\ud[89a-f][0-9a-f]{2}/i);
      }),
      { numRuns: 500 },
    );
  });

  it("keep undefined, -0, NaN, infinities, dates and bigints", () => {
    const value = {
      missing: undefined,
      list: [undefined, -0, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY],
      when: new Date("2023-10-03T18:35:54.123Z"),
      big: 2n ** 80n,
    };
    expect(roundTrip(value)).toStrictEqual(value);
    expect(roundTrip(undefined)).toBeUndefined();
  });

  it("keep objects whose own keys look like the codec's tag", () => {
    const value = { $tz: "date", v: "not really a date", nested: { $tz: 1 } };
    expect(roundTrip(value)).toStrictEqual(value);
  });

  it("keep strings with NUL characters and unpaired surrogates", () => {
    const value = ["a\u0000b", "\ud800", "x\udfffy", "fine 😀"];
    expect(roundTrip(value)).toStrictEqual(value);
  });

  it("keep a __proto__ key as data", () => {
    const value: unknown = JSON.parse('{"__proto__": {"polluted": true}}');
    const back = roundTrip(value) as Record<string, unknown>;
    expect(Object.getPrototypeOf(back)).toBe(Object.prototype);
    expect(Object.keys(back)).toEqual(["__proto__"]);
    expect(({} as Record<string, unknown>)["polluted"]).toBeUndefined();
  });

  it("use toJSON when a class instance provides it", () => {
    class Money {
      readonly minor = 1500n;
      toJSON() {
        return { minor: "1500", currency: "COP" };
      }
    }
    expect(roundTrip({ price: new Money() })).toStrictEqual({ price: { minor: "1500", currency: "COP" } });
  });

  it.each([
    ["a Map", new Map([[1, 2]]), "$"],
    ["a Set inside an object", { tags: new Set(["a"]) }, "$.tags"],
    ["a function", { fn: () => 1 }, "$.fn"],
    ["a symbol", [Symbol("s")], "$[0]"],
    ["a class instance", { at: new (class Point {})() }, "$.at"],
    ["an invalid Date", { d: new Date(Number.NaN) }, "$.d"],
    ["a key with a NUL character", { "a\u0000": 1 }, "$"],
  ])("refuse %s and name where it is", (_label, value, path) => {
    const attempt = () => encode(value);
    expect(attempt).toThrow(SerializationError);
    expect(attempt).toThrow(path === "$" ? /at \$:/ : new RegExp(`at ${path.replace(/[$[\]]/g, "\\$&")}:`));
  });

  it("refuse circular references", () => {
    const value: Record<string, unknown> = { a: 1 };
    value["self"] = value;
    expect(() => encode(value)).toThrow(/circular/);
  });

  it("allow the same object twice when it is not circular", () => {
    const shared = { n: 1 };
    expect(roundTrip([shared, shared])).toStrictEqual([{ n: 1 }, { n: 1 }]);
  });

  it("refuse unknown tags when decoding", () => {
    expect(() => decode({ $tz: "future-kind", v: 1 })).toThrow(SerializationError);
  });
});

describe("serializeError", () => {
  it("keeps name, message, code and stack of an Error", () => {
    const error = Object.assign(new TypeError("bad input"), { code: "E_INPUT" });
    expect(serializeError(error)).toMatchObject({ name: "TypeError", message: "bad input", code: "E_INPUT" });
    expect(serializeError(error).stack).toContain("bad input");
  });

  it("describes values thrown that are not errors", () => {
    expect(serializeError("plain text")).toEqual({ name: "NonError", message: "plain text" });
    expect(serializeError({ reason: 42 })).toEqual({ name: "NonError", message: '{"reason":42}' });
    expect(serializeError(undefined)).toEqual({ name: "NonError", message: "undefined" });
  });

  it("ignores a code that is not a string", () => {
    const error = Object.assign(new Error("x"), { code: 500 });
    expect(serializeError(error).code).toBeUndefined();
  });
});
