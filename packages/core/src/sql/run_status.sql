-- A run's status. $1 run

select status, cancel_requested from tenaz.runs where id = $1;
