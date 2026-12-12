with source as (
    select * from {{ source('raw', 'raw_pull_requests') }}
),

typed as (
    select
        repo,
        (payload->>'number')::bigint as pr_number,
        -- GraphQL returns a null author for deleted accounts; REST names them 'ghost'
        coalesce(payload->'author'->>'login', 'ghost') as author_login,
        coalesce((payload->'author'->>'__typename') = 'Bot' or (payload->'author'->>'login') like '%[bot]', false) as is_bot,
        -- the author's relationship to the repo at fetch time (MEMBER, CONTRIBUTOR, NONE, ...)
        payload->>'authorAssociation' as author_association,
        -- GraphQL state is OPEN, CLOSED or MERGED; a merged PR is also closed
        case (payload->>'state') when 'OPEN' then 'open' else 'closed' end as state,
        (payload->>'createdAt')::timestamptz as created_at,
        (payload->>'updatedAt')::timestamptz as updated_at,
        (payload->>'closedAt')::timestamptz as closed_at,
        (payload->>'mergedAt')::timestamptz as merged_at,
        fetched_at::timestamptz as fetched_at
    from source
)

-- With var window_end set, each PR is shown as it stood at the end: PRs opened
-- after it are dropped, and a merge or close after it has not happened yet
select
    repo,
    pr_number,
    author_login,
    is_bot,
    author_association,
    {% if var('window_end', none) -%}
    case when {{ as_of_end('closed_at') }} is null then 'open' else 'closed' end
    {%- else -%}
    state
    {%- endif %} as state,
    created_at,
    updated_at,
    {{ as_of_end('closed_at') }} as closed_at,
    {{ as_of_end('merged_at') }} as merged_at,
    fetched_at
from typed
where {{ before_end('created_at') }}
