import { createDatabase, databaseUrl, dropDatabase, repoMigrationsDir } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, inject, it } from "vitest";
import { createShop, type Shop } from "../../src/shop.ts";

let shop: Shop;
let dbName: string;

beforeAll(async () => {
  dbName = await createDatabase(inject("tenazAdminUrl"));
  shop = createShop({ databaseUrl: databaseUrl(inject("tenazAdminUrl"), dbName), queue: `shop-${randomUUID()}`, migrationsDir: repoMigrationsDir });
  await shop.setup();
  await shop.addStock("mug", 5);
  void shop.startWorker();
});

afterAll(async () => {
  await shop.close();
  await dropDatabase(inject("tenazAdminUrl"), dbName);
});

describe("the example shop", () => {
  it("reserves stock, charges once, emails, and waits for the shipment", async () => {
    const order = await shop.placeOrder({ orderId: "o-1", sku: "mug", quantity: 2, cardToken: "tok_ok", email: "ana@example.com" });
    await shop.waitUntilWaiting(order.id);
    expect(await shop.stock("mug")).toBe(3);

    await shop.markShipped(order.id, "TRACK-1");
    expect(await order.result({ timeoutMs: 10_000 })).toEqual({ status: "shipped", trackingNumber: "TRACK-1", paymentId: expect.any(String) as string });
    expect(await shop.paymentsFor("o-1")).toHaveLength(1);
    expect(await shop.emailsTo("ana@example.com")).toEqual(["Your order o-1 is confirmed"]);
  });

  it("starts an order once, however often it is placed", async () => {
    const first = await shop.placeOrder({ orderId: "o-2", sku: "mug", quantity: 1, cardToken: "tok_ok", email: "ben@example.com" });
    const again = await shop.placeOrder({ orderId: "o-2", sku: "mug", quantity: 1, cardToken: "tok_ok", email: "ben@example.com" });
    expect(again.id).toBe(first.id);
    await shop.waitUntilWaiting(first.id);
    await shop.markShipped(first.id, "TRACK-2");
    await first.result({ timeoutMs: 10_000 });
    expect(await shop.paymentsFor("o-2")).toHaveLength(1);
  });

  it("gives the stock back and refunds when the card is declined", async () => {
    const before = await shop.stock("mug");
    const order = await shop.placeOrder({ orderId: "o-3", sku: "mug", quantity: 1, cardToken: "tok_declined", email: "cy@example.com" });
    await expect(order.result({ timeoutMs: 10_000 })).rejects.toMatchObject({ error: { name: "StepError", message: expect.stringContaining("declined") as string } });
    expect(await shop.stock("mug")).toBe(before);
    expect(await shop.paymentsFor("o-3")).toEqual([]);
  });

  it("refuses an order for more than is in stock, without charging", async () => {
    const order = await shop.placeOrder({ orderId: "o-4", sku: "mug", quantity: 99, cardToken: "tok_ok", email: "dee@example.com" });
    await expect(order.result({ timeoutMs: 10_000 })).rejects.toMatchObject({ error: { message: expect.stringContaining("only") as string } });
    expect(await shop.paymentsFor("o-4")).toEqual([]);
  });
});
