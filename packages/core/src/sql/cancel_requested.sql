-- Whether the lease holder's run has been asked to cancel. $1 run, $2 fencing token

select cancel_requested from tenaz.runs where id = $1 and fencing_token = $2 and status = 'running';
