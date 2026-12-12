with run as (
    select {{ run_time() }} as run_time
),

months as (
    select unnest(generate_series(
        {{ window_start() }}::date,
        -- last month the window touches; a window_end on the 1st stops at the prior month
        date_trunc('month', run_time - interval 1 microsecond)::date,
        interval 1 month
    ))::date as month
    from run
),

repos as (
    select distinct repo from {{ ref('stg_pull_requests') }}
    union
    select distinct repo from {{ ref('stg_commits') }}
),

spine as (
    select repos.repo, months.month from repos cross join months
),

opened as (
    select
        repo,
        date_trunc('month', created_at)::date as month,
        count(*) as prs_opened,
        median(hours_to_first_review) as median_first_review_hours,
        count(distinct author_login) filter (where not is_bot) as active_contributors
    from {{ ref('fct_pull_requests') }}
    group by all
),

merged as (
    select
        repo,
        date_trunc('month', merged_at)::date as month,
        count(*) as prs_merged,
        median(hours_to_merge) as median_merge_hours
    from {{ ref('fct_pull_requests') }}
    where is_merged
    group by all
),

closed_unmerged as (
    select
        repo,
        date_trunc('month', closed_at)::date as month,
        count(*) as prs_closed_unmerged
    from {{ ref('fct_pull_requests') }}
    where is_closed_unmerged
    group by all
),

commits as (
    select
        repo,
        date_trunc('month', committed_at)::date as month,
        count(*) as commits
    from {{ ref('stg_commits') }}
    group by all
)

select
    s.repo,
    s.month,
    coalesce(o.prs_opened, 0) as prs_opened,
    coalesce(m.prs_merged, 0) as prs_merged,
    coalesce(c.prs_closed_unmerged, 0) as prs_closed_unmerged,
    coalesce(m.prs_merged, 0) / nullif(coalesce(m.prs_merged, 0) + coalesce(c.prs_closed_unmerged, 0), 0)
        as merge_ratio,
    o.median_first_review_hours,
    m.median_merge_hours,
    coalesce(k.commits, 0) as commits,
    coalesce(o.active_contributors, 0) as active_contributors,
    s.month = date_trunc('month', run.run_time)::date as is_partial_month
from spine s
cross join run
left join opened o using (repo, month)
left join merged m using (repo, month)
left join closed_unmerged c using (repo, month)
left join commits k using (repo, month)
order by s.repo, s.month
