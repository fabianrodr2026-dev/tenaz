-- A tenant's id by name, without creating it. $1 name

select id from tenaz.tenants where name = $1;
