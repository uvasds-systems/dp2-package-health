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
        median(hours_to_first_review) as median_hours_to_first_review,
        median(hours_to_merge) as median_hours_to_merge,
        sum(is_merged::int) / nullif(sum(is_merged::int) + sum(is_closed_unmerged::int), 0) as merge_rate,
        avg(has_approving_review::int) filter (where is_merged) as pct_merged_with_approval,
        avg(is_stale::int) filter (where is_open) as pct_open_stale
    from {{ ref('fct_pull_requests') }}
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

monthly as (
    select
        repo,
        regr_slope(commits, month_index) as commit_trend,
        avg(active_contributors) as active_contributors_per_month
    from (
        select *, row_number() over (partition by repo order by month) - 1 as month_index
        from {{ ref('mart_repo_monthly') }}
    )
    where not is_partial_month
    group by repo
)

select
    m.repo,
    coalesce(c.n_commits, 0) / (run.window_days / 7.0) as commits_per_week,
    m.commit_trend,
    p.pct_reviewed_within_7d,
    p.median_hours_to_first_review,
    p.pct_merged_with_approval,
    p.median_hours_to_merge,
    p.merge_rate,
    p.pct_open_stale,
    coalesce(r.n_releases, 0) / (run.window_days / 365.25) as releases_per_year,
    r.release_interval_cv,
    m.active_contributors_per_month
from monthly m
cross join run
left join commits c using (repo)
left join prs p using (repo)
left join releases r using (repo)
order by m.repo
