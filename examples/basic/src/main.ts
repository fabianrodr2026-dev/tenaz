// The example shop's command line. Set DATABASE_URL, then:
//   node src/main.ts setup                                  apply the tenaz schema and the shop's tables
//   node src/main.ts stock <sku> <quantity>                 add stock
//   node src/main.ts worker                                 run a worker until Ctrl-C
//   node src/main.ts order <orderId> <sku> <qty> [card]     place an order (card tok_declined is declined)
//   node src/main.ts ship <runId> <trackingNumber>          the warehouse shipped it
//   node src/main.ts status <runId>                         show an order's run
import { createShop } from "./shop.ts";

const databaseUrl = process.env["DATABASE_URL"];
if (!databaseUrl) {
  console.error("Set DATABASE_URL to the shop's PostgreSQL database.");
  process.exit(2);
}

const [command, ...args] = process.argv.slice(2);
const shop = createShop({ databaseUrl });

try {
  switch (command) {
    case "setup":
      await shop.setup();
      console.log("schema ready");
      break;
    case "stock":
      await shop.addStock(args[0]!, Number(args[1]));
      console.log(`${args[0]}: ${await shop.stock(args[0]!)} available`);
      break;
    case "worker": {
      const stop = () => void shop.close();
      process.once("SIGINT", stop);
      process.once("SIGTERM", stop);
      console.log("worker running; Ctrl-C to stop");
      await shop.startWorker();
      break;
    }
    case "order": {
      const [orderId, sku, quantity, cardToken = "tok_ok"] = args;
      const run = await shop.placeOrder({ orderId: orderId!, sku: sku!, quantity: Number(quantity), cardToken, email: `${orderId}@example.com` });
      console.log(run.id);
      break;
    }
    case "ship":
      await shop.markShipped(args[0]!, args[1]!);
      console.log("shipped");
      break;
    case "status": {
      const run = await shop.tenaz.getRun(args[0]!);
      console.log(run ? JSON.stringify({ status: run.status, output: run.output, error: run.error?.message ?? null }) : "no such run");
      break;
    }
    case undefined:
    default:
      console.error("commands: setup, stock, worker, order, ship, status (see the top of src/main.ts)");
      process.exitCode = 2;
  }
} finally {
  await shop.close();
}
