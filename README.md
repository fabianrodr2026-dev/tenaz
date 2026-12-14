# Tenaz

Durable workflows on PostgreSQL, for TypeScript.

You write a workflow as an ordinary async function. Tenaz saves the result of every step in PostgreSQL, so when a worker crashes, gets redeployed or loses its connection halfway through, another worker picks the run up and replays it from the last saved step. Steps that already finished aren't run again. There's no separate server to operate: the database is the engine, and workers are just your Node processes.

## What's in it

- **Runs** started with an idempotency key, so starting the same thing twice gives you the same run.
- **Steps** with retries and backoff. Each step gets a stable idempotency key (`<runId>:<seq>`) you can pass to services that deduplicate.
- **`ctx.tx`**, a step that runs your SQL in the same transaction as its checkpoint, so writes to your own tables happen exactly once.
- **Durable timers** (`ctx.sleep`, `ctx.sleepUntil`) and **signals** (`ctx.waitForEvent`, `tenaz.signal`), with dedup keys and timeouts. A run gives up its lease while it waits.
- **Child runs**, **sagas** with compensations, **cancellation** delivered at a saved point, and **retry from the last checkpoint** for a failed run.
- **Cron schedules** with time zones, one run per slot no matter how many workers are ticking.
- **Versioning**: runs keep the version they started with, and `ctx.patched()` lets new code take a new path without breaking runs already in flight.
- Leases with heartbeats, a reaper for dead workers, and a fencing token on every claim, so a worker that wakes up after a long pause can't write over the run someone else now owns.
- An append-only history per run, metrics, health checks, tracing hooks, a CLI and an operator console you can mount in your admin area.

## A workflow

```ts
import { defineWorkflow, NonRetryableError, Tenaz } from "@tenaz/sdk";

const fulfilOrder = defineWorkflow({ name: "shop.fulfilOrder", version: "1" }, async (ctx, order: Order) =>
  ctx.saga(async (saga) => {
    // Reserve stock in the shop's own tables, exactly once.
    await ctx.tx("reserve-stock", async (sql) => {
      const res = await sql.query(
        "update shop.stock set available = available - $2 where sku = $1 and available >= $2",
        [order.sku, order.quantity],
      );
      if (res.rowCount === 0) throw new NonRetryableError("out of stock");
    });
    saga.add("release-stock", () => releaseStock(order.orderId));

    // A call to the outside world, retried, with a key the provider can dedupe on.
    const paymentId = await ctx.step("charge-card", ({ idempotencyKey }) => charge(order, idempotencyKey), {
      retries: 3,
      backoff: { initial: "200ms" },
    });
    saga.add("refund", () => refund(paymentId));

    // Wait up to a week for the warehouse to say it shipped.
    const shipped = await ctx.waitForEvent<{ trackingNumber: string }>("shipped", { timeout: "7d" });
    return shipped ? { status: "shipped", ...shipped } : { status: "awaiting shipment" };
  }),
);

const tenaz = new Tenaz({ connectionString: process.env.DATABASE_URL, tenant: "shop" });
const worker = tenaz.worker({ queue: "shop", workflows: [fulfilOrder] });
const running = worker.run(); // runs until worker.stop()

const run = await tenaz.start(fulfilOrder, order, { idempotencyKey: `order:${order.orderId}`, queue: "shop" });
// later, from the warehouse system
await tenaz.signal(run.id, "shipped", { trackingNumber: "TRK-1001" });
```

The workflow function can run more than once for the same run while it replays, so it has to be deterministic. Time, randomness and I/O go inside steps, or through `ctx.now()`, `ctx.random()` and `ctx.uuid()`, which save their value the first time.

The full version of this is in [`examples/basic`](examples/basic).

## Requirements

- Node.js 26 or newer (it runs the TypeScript sources directly)
- pnpm 12
- PostgreSQL 18 (Tenaz uses `uuidv7()`)

## Getting started

```sh
pnpm install
cp .env.example .env
docker compose up -d --wait postgres   # or point DATABASE_URL at your own PostgreSQL 18
pnpm migrate
pnpm test
```

`make` has the same tasks (`make install`, `make up`, `make migrate`, `make check`).

To try the example app, with `DATABASE_URL` set in your shell:

```sh
cd examples/basic
node src/main.ts setup
node src/main.ts stock mug 10
node src/main.ts worker            # in one terminal
node src/main.ts order o-1 mug 2   # in another, prints the run id
node src/main.ts ship <runId> TRK-1001
node src/main.ts status <runId>
```

## Packages

| Package | What it is |
|---|---|
| `@tenaz/sdk` | `defineWorkflow`, the `Tenaz` client and the worker |
| `@tenaz/core` | The SQL for runs, leases, checkpoints, timers, signals and schedules |
| `@tenaz/migrations` | The schema as numbered SQL migrations, and a runner |
| `@tenaz/cli` | `tenaz list`, `inspect`, `history`, `retry`, `cancel`, `signal`, `schedules` |
| `@tenaz/console` | A request handler for an operator console: runs, run detail, schedules, queue health, metrics |
| `@tenaz/testkit` | Starts throwaway PostgreSQL servers for tests |

The CLI reads `DATABASE_URL` (or `--database-url`):

```sh
pnpm tenaz list --status failed
pnpm tenaz inspect <runId>
pnpm tenaz retry <runId>
```

## Tests, chaos runs and the benchmark

```sh
pnpm test:fast          # unit tests
pnpm test:integration   # against a real PostgreSQL
pnpm check              # typecheck, lint and every test
```

Tests start their own PostgreSQL 18 from the `embedded-postgres` package, unless `TENAZ_TEST_DATABASE_URL` points at a server they're allowed to create databases on.

The chaos harness runs several worker processes against a set of workloads and, from a seed, kills workers, pauses them for longer than their lease, and restarts PostgreSQL. Afterwards a checker reads the whole database and looks for broken invariants: a run that was accepted but is missing, a step saved twice, a side effect applied more than once, money appearing or disappearing in a small bank workload, a signal consumed twice, two runs for one cron slot, a retry that came before its backoff allowed.

```sh
pnpm chaos --seed 123                 # one run, faults from that seed
pnpm chaos --seed 123 --faults none   # same workload, no faults
pnpm soak                             # longer run, no faults
pnpm bench --min-throughput 50        # fails if throughput drops below the floor
```

The same seed always gives the same fault schedule, so a failing seed can be replayed.

## License

[MIT](LICENSE)
