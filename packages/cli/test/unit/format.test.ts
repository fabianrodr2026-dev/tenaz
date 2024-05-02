import { describe, expect, it } from "vitest";
import { formatTable, preview } from "../../src/format.ts";

describe("formatTable", () => {
  it("lines columns up under their headers", () => {
    expect(
      formatTable(
        ["ID", "STATUS"],
        [
          ["a1", "running"],
          ["b22", "failed"],
        ],
      ),
    ).toEqual(["ID   STATUS", "a1   running", "b22  failed"]);
  });

  it("says so when there are no rows", () => {
    expect(formatTable(["ID"], [])).toEqual(["(none)"]);
  });
});

describe("preview", () => {
  it("shows values as short one-line JSON", () => {
    expect(preview({ a: 1 })).toBe('{"a":1}');
    expect(preview(undefined)).toBe("-");
    expect(preview(10n)).toBe("10");
    expect(preview("x".repeat(100), 10)).toBe(`"xxxxxxxx…`);
  });
});
