import { defineWorkflow } from "@tenaz/sdk";

export const ACCOUNTS = 10;
export const INITIAL_BALANCE = 1_000;

/** The bank the transfer workload moves money in. Run it once on a fresh chaos database. */
export const CHAOS_SCHEMA_SQL = `
create schema if not exists chaos;
create table if not exists chaos.accounts (id int primary key, balance bigint not null);
-- One row per applied transfer, deliberately without a unique key: a double apply must be visible, not rejected.
create table if not exists chaos.transfer_log (
  run_id     uuid not null,
  amount     bigint not null,
  applied_at timestamptz not null default clock_timestamp()
);
insert into chaos.accounts select g, ${INITIAL_BALANCE} from generate_series(1, ${ACCOUNTS}) g on conflict do nothing;
`;

export interface TransferInput {
  readonly from: number;
  readonly to: number;
  readonly amount: number;
}

export interface TransferOutput {
  readonly moved: number;
}

/** Moves money between two accounts in one ctx.tx step (invariant I5: exactly once, total unchanged). */
export const transferWorkflow = defineWorkflow(
  { name: "chaos.transfer", version: "1" },
  async (ctx, input: TransferInput): Promise<TransferOutput> => {
    const moved = await ctx.tx(
      "move",
      async (sql) => {
        // Lock the two accounts in id order, so concurrent transfers cannot deadlock.
        await sql.query("select id from chaos.accounts where id in ($1, $2) order by id for update", [input.from, input.to]);
        await sql.query("update chaos.accounts set balance = balance - $2 where id = $1", [input.from, input.amount]);
        await sql.query("update chaos.accounts set balance = balance + $2 where id = $1", [input.to, input.amount]);
        await sql.query("insert into chaos.transfer_log (run_id, amount) values ($1, $2)", [ctx.runId, input.amount]);
        await sql.query("select pg_sleep(0.02)"); // keep the transaction open long enough for faults to land in it
        return input.amount;
      },
      { retries: 5, backoff: { initial: 50 } },
    );
    return { moved };
  },
);

export function expectedTransfer(input: TransferInput): TransferOutput {
  return { moved: input.amount };
}
