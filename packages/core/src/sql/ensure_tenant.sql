-- Get or create a tenant by name. The no-op update makes a concurrent caller wait and return the same row.

insert into tenaz.tenants (name) values ($1)
on conflict (name) do update set name = excluded.name
returning id;
