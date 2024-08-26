import { migrate } from "@tenaz/migrations";
import { defineWorkflow, NonRetryableError, Tenaz, type RunHandle } from "@tenaz/sdk";
import { readFileSync } from "node:fs";
import type pg from "pg";

export interface Order {
  readonly orderId: string;
  readonly sku: string;
  readonly quantity: number;
  /** "tok_declined" makes the fake provider decline the card. */
  readonly cardToken: string;
  readonly email: string;
}

export interface Fulfilled {
  readonly status: "shipped" | "awaiting shipment";
  readonly trackingNumber?: string;
  readonly paymentId: string;
}

const PRICE_MINOR = 1_250_000; // 12,500.00 in minor units: money is whole numbers, never floats

/** The fake payment provider: deduplicates on the idempotency key, so a retried or replayed charge is applied once. */
async function charge(pool: pg.Pool, order: Order, idempotencyKey: string): Promise<string> {
  if (order.cardToken === "tok_declined") throw new NonRetryableError("card declined", { code: "card_declined" });
  await new Promise((resolve) => setTimeout(resolve, 200)); // a real provider takes a moment to answer
  await pool.query("insert into shop.payments (idempotency_key, order_id, amount_minor) values ($1, $2, $3) on conflict do nothing", [
    idempotencyKey,
    order.orderId,
    PRICE_MINOR * order.quantity,
  ]);
  return idempotencyKey;
}

async function refund(pool: pg.Pool, paymentId: string): Promise<void> {
  await pool.query("update shop.payments set refunded = true where idempotency_key = $1", [paymentId]);
}

async function sendEmail(pool: pg.Pool, idempotencyKey: string, recipient: string, subject: string): Promise<void> {
  await pool.query("insert into shop.emails (idempotency_key, recipient, subject) values ($1, $2, $3) on conflict do nothing", [
    idempotencyKey,
    recipient,
    subject,
  ]);
}

/** Gives reserved stock back once, however often the undo runs. */
async function releaseStock(pool: pg.Pool, orderId: string): Promise<void> {
  await pool.query(
    `with released as (
       update shop.reservations set released = true where order_id = $1 and not released returning sku, quantity
     )
     update shop.stock s set available = s.available + r.quantity from released r where s.sku = r.sku`,
    [orderId],
  );
}

/**
 * The order workflow, as a saga: reserve stock (ctx.tx, exactly once), charge the card (a retried step with an
 * idempotency key), confirm by email, then wait up to a week for the warehouse's "shipped" signal. If a step
 * fails, the stock goes back and the payment is refunded.
 */
export function createFulfilOrder(pool: pg.Pool) {
  return defineWorkflow({ name: "shop.fulfilOrder", version: "1" }, async (ctx, order: Order): Promise<Fulfilled> =>
    ctx.saga(async (saga) => {
      await ctx.tx("reserve-stock", async (sql) => {
        const reserved = await sql.query(
          "update shop.stock set available = available - $2 where sku = $1 and available >= $2 returning available",
          [order.sku, order.quantity],
        );
        if (reserved.rowCount === 0) {
          const left = await sql.query<{ available: number }>("select available from shop.stock where sku = $1", [order.sku]);
          throw new NonRetryableError(`only ${left.rows[0]?.available ?? 0} ${order.sku} left`, { code: "out_of_stock" });
        }
        await sql.query("insert into shop.reservations (order_id, sku, quantity) values ($1, $2, $3)", [order.orderId, order.sku, order.quantity]);
      });
      saga.add("release-stock", () => releaseStock(pool, order.orderId));

      const paymentId = await ctx.step("charge-card", ({ idempotencyKey }) => charge(pool, order, idempotencyKey), {
        retries: 3,
        backoff: { initial: "200ms" },
      });
      saga.add("refund", () => refund(pool, paymentId));

      await ctx.step("send-confirmation", ({ idempotencyKey }) =>
        sendEmail(pool, idempotencyKey, order.email, `Your order ${order.orderId} is confirmed`),
      );

      const shipment = await ctx.waitForEvent<{ trackingNumber: string }>("shipped", { timeout: "7d" });
      return shipment ? { status: "shipped", trackingNumber: shipment.trackingNumber, paymentId } : { status: "awaiting shipment", paymentId };
    }),
  );
}

export interface ShopOptions {
  readonly databaseUrl: string;
  /** Defaults to "shop". */
  readonly queue?: string;
  /** Where the tenaz migrations are. Defaults to the SQL shipped in @tenaz/migrations. */
  readonly migrationsDir?: string | URL;
}

export type Shop = ReturnType<typeof createShop>;

/** Everything the example app does, for its command line and its tests. */
export function createShop(options: ShopOptions) {
  const tenaz = new Tenaz({ connectionString: options.databaseUrl, tenant: "shop" });
  const queue = options.queue ?? "shop";
  const fulfilOrder = createFulfilOrder(tenaz.pool);

  return {
    tenaz,
    fulfilOrder,

    /** Applies the tenaz schema and the shop's tables. Safe to run again. */
    async setup(): Promise<void> {
      const client = await tenaz.pool.connect();
      try {
        await migrate(client, options.migrationsDir ? { dir: options.migrationsDir } : {});
        await client.query(readFileSync(new URL("./schema.sql", import.meta.url), "utf8"));
      } finally {
        client.release();
      }
    },

    async addStock(sku: string, quantity: number): Promise<void> {
      await tenaz.pool.query(
        "insert into shop.stock (sku, available) values ($1, $2) on conflict (sku) do update set available = shop.stock.available + excluded.available",
        [sku, quantity],
      );
    },

    /** Runs a worker until close(). */
    startWorker(): Promise<void> {
      return tenaz.worker({ queue, workflows: [fulfilOrder], pollMs: 100 }).run();
    },

    /** Starts an order. Placing the same order id again returns the first run. */
    placeOrder(order: Order): Promise<RunHandle<Fulfilled>> {
      return tenaz.start(fulfilOrder, order, { queue, idempotencyKey: `order:${order.orderId}` });
    },

    /** The warehouse reports the shipment. Sending it twice is harmless. */
    async markShipped(runId: string, trackingNumber: string): Promise<void> {
      await tenaz.signal(runId, "shipped", { trackingNumber }, { dedupKey: `shipped:${runId}` });
    },

    async waitUntilWaiting(runId: string, timeoutMs = 10_000): Promise<void> {
      const deadline = Date.now() + timeoutMs;
      while ((await tenaz.getRun(runId))?.status !== "waiting") {
        if (Date.now() > deadline) throw new Error(`Run ${runId} did not reach the shipment wait`);
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
    },

    async stock(sku: string): Promise<number> {
      const { rows } = await tenaz.pool.query<{ available: number }>("select available from shop.stock where sku = $1", [sku]);
      return rows[0]?.available ?? 0;
    },

    async paymentsFor(orderId: string): Promise<string[]> {
      const { rows } = await tenaz.pool.query<{ idempotency_key: string }>(
        "select idempotency_key from shop.payments where order_id = $1 and not refunded",
        [orderId],
      );
      return rows.map((r) => r.idempotency_key);
    },

    async emailsTo(recipient: string): Promise<string[]> {
      const { rows } = await tenaz.pool.query<{ subject: string }>("select subject from shop.emails where recipient = $1", [recipient]);
      return rows.map((r) => r.subject);
    },

    close(): Promise<void> {
      return tenaz.close();
    },
  };
}
