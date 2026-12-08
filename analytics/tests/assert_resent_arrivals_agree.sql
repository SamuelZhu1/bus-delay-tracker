-- A re-sent arrival must be the same arrival. The detector is deterministic, so a replay
-- after a crash produces identical copies; two copies that disagree mean the replay saw
-- different input or something rewrote the record.
select
    arrival_id,
    count(*) as copies
from {{ ref('stg_arrivals') }}
group by arrival_id
having count(distinct actual_ts) > 1 or count(distinct stop_id) > 1
