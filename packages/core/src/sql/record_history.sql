-- Add an event to the history log for a run, e.g. a worker noticing it lost a lease.
-- Not guarded: these events describe what a worker saw, they change no state.
-- $1 run, $2 type, $3 seq, $4 fencing token, $5 worker id, $6 data

insert into tenaz.history (tenant_id, run_id, type, seq, fencing_token, worker_id, data)
select tenant_id, id, $2, $3, $4, $5, $6 from tenaz.runs where id = $1;
