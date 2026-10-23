with run as (
    select
        {{ run_time() }} as run_time,
        date_diff('day', {{ window_start() }}, {{ run_time() }}) as window_days
),

commits as (
    select repo, count(*) as n_commits
    from {{ ref('stg_commits') }}
    where committed_at >= {{ window_start() }}
    group by repo
),

prs as (
    select
        repo,
        -- only PRs old enough to have had a full 7 days to be reviewed
        avg(reviewed_within_7d::int) filter (where created_at <= run.run_time - interval 7 day)
            as pct_reviewed_within_7d,
        -- outside contributors: not an org member, owner, or collaborator, and not a bot
        count(*) filter (where is_merged and is_external)
            / nullif(count(*) filter (where (is_merged or is_closed_unmerged) and is_external), 0)
            as merge_rate_external,
        avg(is_stale::int) filter (where is_open) as pct_open_stale
    from (
        select
            *,
            not is_bot and author_association not in ('OWNER', 'MEMBER', 'COLLABORATOR') as is_external
        from {{ ref('fct_pull_requests') }}
    )
    cross join run
    group by repo
),

releases as (
    select
        repo,
        count(*) as n_releases,
        stddev_samp(days_since_previous) / nullif(avg(days_since_previous), 0) as release_interval_cv
    from {{ ref('fct_releases') }}
    group by repo
),

-- Non-bot PR authors: PRs opened, PRs merged, and distinct quarters active
authors as (
    select
        repo,
        author_login,
        count(*) filter (where is_merged) as merged,
        count(distinct date_trunc('quarter', created_at)) as quarters
    from {{ ref('fct_pull_requests') }}
    where not is_bot and author_login is not null
    group by all
),

contributors as (
    select
        repo,
        avg((quarters >= 2)::int) as returning_contributor_share,
        -- concentration: share of merged PRs authored by the single most prolific author
        max(merged) / nullif(sum(merged), 0) as top_author_share
    from authors
    group by repo
),

monthly as (
    select
        repo,
        -- slope as a share of the mean month, so repos of different size compare
        regr_slope(active_contributors, month_index) / nullif(avg(active_contributors), 0)
            as contributor_trend_pct
    from (
        select *, row_number() over (partition by repo order by month) - 1 as month_index
        from {{ ref('mart_repo_monthly') }}
    )
    where not is_partial_month
    group by repo
)

select
    m.repo,
    p.pct_reviewed_within_7d,
    p.merge_rate_external,
    p.pct_open_stale,
    k.top_author_share,
    k.returning_contributor_share,
    r.release_interval_cv,
    m.contributor_trend_pct,
    -- descriptive only (volume rates, not scored); reported by Task 4
    coalesce(c.n_commits, 0) / (run.window_days / 7.0) as commits_per_week,
    coalesce(r.n_releases, 0) / (run.window_days / 365.25) as releases_per_year
from monthly m
cross join run
left join commits c using (repo)
left join prs p using (repo)
left join releases r using (repo)
left join contributors k using (repo)
order by m.repo
