  What to do about it
  1. Before accepting any invites, all three of you should go to Settings → Notifications
     and turn off Automatically watch repositories. This removes most of the volume.
  2. Accept the invites in bulk instead of clicking each email:
  gh api /user/repository_invitations --paginate -q '.[].id' \
    | xargs -I{} gh api -X PATCH /user/repository_invitations/{}
  3. If any of you already accepted with auto-watch on, unwatch in bulk with gh api -X
     DELETE /repos/OWNER/REPO/subscription for each repo.
  4. Add an email filter on notifications@github.com with the repo-name pattern.

## Task 4: Validation results (2026-10-23)

`validate(repos)` runs after `dbt_build()`; logs to console and `logs/4_validate.log`.

**Completeness checks** (any mismatch fails the flow):
1. **Files to raw tables:** for each repo and endpoint, landed files are read with Task 2's ID logic; every distinct `(repo, id)` must be in the raw table. Logs landed, distinct, raw and missing counts. Raw rows with no matching file only warn, since landed files are never deleted.
2. **Raw tables to staging:** raw row count minus rows staging drops on purpose (`PENDING` reviews, draft releases) must equal the staging model's count. Currently 0 of each dropped.
3. **Monthly commits:** every complete month in `mart_repo_monthly` must have commits. All 33 complete months do for all three repos.
4. All failures are collected and raised together as one `ValidationError`.

**Outlier detection** (report only; nothing capped or dropped):
- **Time to merge:** flagged if `hours_to_merge` > Q3 + 1.5×IQR on log10(hours), per repo (log scale because merge times span five orders of magnitude). Flags 27 numpy PRs (cutoff 174 days, longest 907 days), 11 statsmodels PRs (cutoff 128 days), none in networkx.
- **Weekly commits:** flagged if a week's count > Q3 + 3×IQR, per repo. Zero-commit weeks included; current partial week excluded. Each flagged week shows bot commits and share of window commits.
- **Why keep them:** they are real events, and the medians and p90s used downstream are robust to them.

**Descriptive statistics:** per repo, median and p90 hours to first review and to merge (from `fct_pull_requests`); commits per week and releases per year (from `mart_health_inputs`).

| | networkx | numpy | statsmodels |
| --- | --- | --- | --- |
| PRs | 1275 | 5475 | 994 |
| First review median / p90 (h) | 12.7 / 257.8 | 7.4 / 167.1 | 14.5 / 490.0 |
| Merged | 825 | 4384 | 823 |
| Merge median / p90 (h) | 60.9 / 1088.1 | 5.9 / 226.4 | 3.8 / 260.2 |
| Commits per week | 6.1 | 52.3 | 19.0 |
| Releases per year | 4.6 | 15.0 | 2.1 |

**Affects Task 5:** statsmodels has 9 flagged weeks holding 55.6% of its window commits. Not isolated bursts: commits went from ~30/month to 158–802/month starting June 2026, almost all from one maintainer (`bashtage`, ~1,430 commits), not bots. This lifts statsmodels' `commits_per_week` and `commit_trend` considerably; worth addressing when justifying weights.
