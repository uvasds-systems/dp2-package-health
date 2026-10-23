with source as (
    select * from {{ source('raw', 'raw_pull_requests') }}
    qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
)

select
    repo,
    (payload->>'number')::bigint as pr_number,
    payload->'user'->>'login' as author_login,
    coalesce((payload->'user'->>'type') = 'Bot' or (payload->'user'->>'login') like '%[bot]', false) as is_bot,
    -- the author's relationship to the repo at fetch time (MEMBER, CONTRIBUTOR, NONE, ...)
    payload->>'author_association' as author_association,
    payload->>'state' as state,
    (payload->>'created_at')::timestamptz as created_at,
    (payload->>'updated_at')::timestamptz as updated_at,
    (payload->>'closed_at')::timestamptz as closed_at,
    (payload->>'merged_at')::timestamptz as merged_at,
    fetched_at::timestamptz as fetched_at
from source
