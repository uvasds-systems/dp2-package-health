with source as (
    select * from {{ source('raw', 'raw_pr_reviews') }}
    qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
)

select
    repo,
    (payload->>'id')::bigint as review_id,
    regexp_extract(payload->>'pull_request_url', '(\d+)$', 1)::bigint as pr_number,
    payload->'user'->>'login' as reviewer_login,
    coalesce((payload->'user'->>'type') = 'Bot' or (payload->'user'->>'login') like '%[bot]', false) as is_bot,
    payload->>'state' as state,
    (payload->>'submitted_at')::timestamptz as submitted_at,
    fetched_at::timestamptz as fetched_at
from source
-- PENDING reviews have not been submitted and carry no submitted_at
where payload->>'state' <> 'PENDING'
