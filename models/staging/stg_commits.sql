with source as (
    select * from {{ source('raw', 'raw_commits') }}
)

select
    repo,
    payload->>'oid' as sha,
    -- author.user is null when the commit email isn't linked to a GitHub account
    payload->'author'->'user'->>'login' as author_login,
    -- GraphQL's GitActor.user resolves bot accounts by their full login (e.g. dependabot[bot])
    coalesce((payload->'author'->'user'->>'login') like '%[bot]', false) as is_bot,
    -- authoredDate is the REST commit.author.date
    (payload->>'authoredDate')::timestamptz as committed_at,
    fetched_at::timestamptz as fetched_at
from source
-- commits after the window end (var window_end, if set) are outside the window
where {{ before_end("(payload->>'authoredDate')::timestamptz") }}
