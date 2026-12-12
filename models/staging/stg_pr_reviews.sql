with source as (
    select * from {{ source('raw', 'raw_pr_reviews') }}
)

select
    repo,
    (payload->>'databaseId')::bigint as review_id,
    -- each review node carries its PR (pullRequest { number }); no URL parsing needed
    (payload->'pullRequest'->>'number')::bigint as pr_number,
    -- GraphQL returns a null author for deleted accounts; REST names them 'ghost'
    coalesce(payload->'author'->>'login', 'ghost') as reviewer_login,
    coalesce((payload->'author'->>'__typename') = 'Bot' or (payload->'author'->>'login') like '%[bot]', false) as is_bot,
    payload->>'state' as state,
    (payload->>'submittedAt')::timestamptz as submitted_at,
    fetched_at::timestamptz as fetched_at
from source
-- PENDING reviews have not been submitted and carry no submittedAt; reviews after
-- the window end (var window_end, if set) are outside the window
where (payload->>'state') <> 'PENDING'
  and {{ before_end("(payload->>'submittedAt')::timestamptz") }}
