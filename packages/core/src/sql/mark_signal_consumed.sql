-- A signal is consumed once, by one wait step. $1 signal, $2 seq of the wait step

update tenaz.signals set consumed_by_seq = $2 where id = $1 and consumed_by_seq is null;
