-- Forget a run's steps and attempts from one position on, so a retry runs them again. $1 run, $2 first seq

with removed_steps as (
  delete from tenaz.steps where run_id = $1 and seq >= $2 returning seq
), removed_attempts as (
  delete from tenaz.step_attempts where run_id = $1 and seq >= $2 returning seq
)
select (select count(*) from removed_steps)::int as steps, (select count(*) from removed_attempts)::int as attempts;
