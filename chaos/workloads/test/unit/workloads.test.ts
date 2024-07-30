import { afterEach, describe, expect, it } from "vitest";
import { expectedOutput, mockClient, randomFrom, startRecordingMock, valueFor, type RecordingMock } from "../../src/index.ts";

describe("valueFor", () => {
  it("is deterministic and between 1 and 1000", () => {
    for (let i = 1; i <= 200; i++) {
      const v = valueFor(42, i);
      expect(v).toBe(valueFor(42, i));
      expect(v).toBeGreaterThanOrEqual(1);
      expect(v).toBeLessThanOrEqual(1000);
    }
    expect(valueFor(1, 1)).not.toBe(valueFor(2, 1));
  });
});

describe("randomFrom", () => {
  it("repeats the same sequence for the same seed", () => {
    const a = randomFrom(7);
    const b = randomFrom(7);
    const seqA = Array.from({ length: 5 }, () => a.next());
    expect(Array.from({ length: 5 }, () => b.next())).toEqual(seqA);
    expect(seqA.every((x) => x >= 0 && x < 1)).toBe(true);
    expect(randomFrom(8).next()).not.toBe(seqA[0]);
    expect(randomFrom(3).int(5, 9)).toBeGreaterThanOrEqual(5);
  });
});

describe("expectedOutput", () => {
  it("adds up the values of a linear run", () => {
    const input = { steps: 3, seed: 9 };
    expect(expectedOutput("chaos.linear", input)).toEqual({ total: valueFor(9, 1) + valueFor(9, 2) + valueFor(9, 3) });
  });

  it("knows nothing about other workflows", () => {
    expect(expectedOutput("other", {})).toBeUndefined();
  });
});

describe("recording mock", () => {
  let mock: RecordingMock | undefined;
  afterEach(async () => {
    await mock?.close();
    mock = undefined;
  });

  it("applies each key once and answers repeats with the first value", async () => {
    mock = await startRecordingMock();
    const client = mockClient(mock.url);
    expect(await client.apply("run:1", 10)).toBe(10);
    expect(await client.apply("run:1", 99)).toBe(10);
    expect(await client.apply("run:2", 20)).toBe(20);

    expect(mock.deliveries.map((d) => [d.key, d.value, d.duplicate])).toEqual([
      ["run:1", 10, false],
      ["run:1", 99, true],
      ["run:2", 20, false],
    ]);
    expect([...mock.applied]).toEqual([
      ["run:1", 10],
      ["run:2", 20],
    ]);
  });

  it("can fail the first deliveries of a key, and applies only a successful one", async () => {
    mock = await startRecordingMock({ failFirst: (key) => (key === "flaky" ? 2 : 0) });
    const client = mockClient(mock.url);
    await expect(client.apply("flaky", 5)).rejects.toThrow(/500/);
    await expect(client.apply("flaky", 5)).rejects.toThrow(/500/);
    expect(await client.apply("flaky", 5)).toBe(5);
    expect(await client.apply("steady", 1)).toBe(1);
    expect(mock.deliveries.map((d) => [d.key, d.failed])).toEqual([
      ["flaky", true],
      ["flaky", true],
      ["flaky", false],
      ["steady", false],
    ]);
    expect([...mock.applied]).toEqual([
      ["flaky", 5],
      ["steady", 1],
    ]);
  });

  it("rejects a bad request", async () => {
    mock = await startRecordingMock();
    const response = await fetch(`${mock.url}/apply`, { method: "POST", body: "{}" });
    expect(response.status).toBe(400);
  });
});
