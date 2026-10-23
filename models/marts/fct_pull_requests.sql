with prs as (
    select * from {{ ref('stg_pull_requests') }}
    where created_at >= {{ window_start() }}
),

-- Reviews that count: not by a bot and not by the PR's own author
qualifying_reviews as (
    select
        r.repo,
        r.pr_number,
        min(r.submitted_at) as first_review_at,
        bool_or(r.state = 'APPROVED') as has_approving_review
    from {{ ref('stg_pr_reviews') }} r
    join prs p using (repo, pr_number)
    where not r.is_bot
      and r.reviewer_login is distinct from p.author_login
    group by r.repo, r.pr_number
),

joined as (
    select
        p.*,
        p.merged_at is not null as is_merged,
        p.state = 'closed' and p.merged_at is null as is_closed_unmerged,
        p.state = 'open' as is_open,
        r.first_review_at,
        coalesce(r.has_approving_review, false) as has_approving_review,
        date_diff('second', p.created_at, r.first_review_at) / 3600.0 as hours_to_first_review,
        date_diff('second', p.created_at, p.merged_at) / 3600.0 as hours_to_merge,
        date_diff('second', p.created_at, p.closed_at) / 3600.0 as hours_to_close
    from prs p
    left join qualifying_reviews r using (repo, pr_number)
)

select
    repo,
    pr_number,
    author_login,
    is_bot,
    author_association,
    state,
    created_at,
    updated_at,
    closed_at,
    merged_at,
    is_merged,
    is_closed_unmerged,
    is_open,
    first_review_at,
    hours_to_first_review,
    coalesce(hours_to_first_review <= 168, false) as reviewed_within_7d,
    hours_to_merge,
    hours_to_close,
    is_open and updated_at < {{ run_time() }} - interval 180 day as is_stale,
    has_approving_review
from joined
