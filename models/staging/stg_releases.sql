with source as (
    select * from {{ source('raw', 'raw_releases') }}
)

select
    repo,
    (payload->>'databaseId')::bigint as release_id,
    payload->>'tagName' as tag_name,
    (payload->>'publishedAt')::timestamptz as published_at,
    (payload->>'isPrerelease')::boolean as prerelease,
    fetched_at::timestamptz as fetched_at
from source
-- drafts are unpublished; releases after the window end (var window_end, if set) are outside it
where not (payload->>'isDraft')::boolean
  and {{ before_end("(payload->>'publishedAt')::timestamptz") }}
