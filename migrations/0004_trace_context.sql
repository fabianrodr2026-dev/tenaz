-- The trace context a run was started with (e.g. a W3C traceparent), so every execution of the run, on any
-- worker and after any recovery, joins the same trace (design 6.4).

alter table tenaz.runs add column trace_context jsonb;
