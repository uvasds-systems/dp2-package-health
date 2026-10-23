import json
import logging
import os
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import httpx
from prefect import flow, task, get_run_logger, unmapped
from prefect.futures import as_completed
from prefect.task_runners import ThreadPoolTaskRunner
from prefect.tasks import exponential_backoff
from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings

API = "https://api.github.com"
REPOS = ["numpy/numpy", "networkx/networkx", "statsmodels/statsmodels"]
# REPOS = ["networkx/networkx"]
WINDOW_START = "2024-01-01T00:00:00Z"
# WINDOW_START = "2026-01-01T00:00:00Z"
RAW_DIR = Path("data/raw")
DB_PATH = Path("packages.duckdb")
LOG_DIR = Path("logs")
DBT_DIR = Path(__file__).parent  # dbt_project.yml and profiles.yml live at the repo root
ODOMETER = Path("odometer.txt")
PER_PAGE = 100
RATE_LIMIT_FLOOR = 50  # pause before the hourly budget reaches zero

# Landing folder -> (raw table, natural key, key type, updated_at source) for Task 2
RAW_TABLES = {
    "commits": ("raw_commits", "rec->>'sha'", "VARCHAR", "rec->'commit'->'committer'->>'date'"),
    "pulls": ("raw_pull_requests", "rec->>'number'", "BIGINT", "rec->>'updated_at'"),
    "reviews": ("raw_pr_reviews", "rec->>'id'", "BIGINT", "rec->>'submitted_at'"),
    "releases": ("raw_releases", "rec->>'id'", "BIGINT", "rec->>'updated_at'"),
}


@contextmanager
def log_to_file(filename: str):
    """Copy all Prefect flow/task log records to logs/<filename> while active.

    Safe to nest (e.g. a per-task file inside the flow-wide file) and to
    enter concurrently from mapped tasks: one handler per file at a time.
    """
    LOG_DIR.mkdir(exist_ok=True)
    path = str((LOG_DIR / filename).resolve())
    prefect_logger = logging.getLogger("prefect")
    if any(getattr(h, "baseFilename", None) == path for h in prefect_logger.handlers):
        yield
        return
    handler = logging.FileHandler(path)
    handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)s - %(message)s"))
    prefect_logger.addHandler(handler)
    try:
        yield
    finally:
        prefect_logger.removeHandler(handler)
        handler.close()


class Odometer:
    """Thread-safe count of GitHub API requests made during one flow run."""

    def __init__(self):
        self._lock = threading.Lock()
        self.count = 0

    def tick(self) -> None:
        with self._lock:
            self.count += 1

    def reset(self) -> None:
        with self._lock:
            self.count = 0


odometer = Odometer()


class TransientHTTPError(Exception):
    """A GitHub error worth retrying (rate limit, 5xx, network, bad body)."""

def _headers() -> dict:
    token = os.environ.get("GH_PAT")
    if not token:
        raise RuntimeError("GH_PAT is not set")
    return {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def _seconds_until_reset(resp: httpx.Response) -> int:
    reset = int(resp.headers.get("X-RateLimit-Reset", time.time() + 60))
    return max(reset - int(time.time()), 0) + 5


def _is_transient(task, task_run, state) -> bool:
    return isinstance(state.result(raise_on_failure=False), TransientHTTPError)


def _read_page(path: Path) -> dict | None:
    """Return a landed page, or None if missing or half-written."""
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text())
    except ValueError:
        path.unlink()
        return None


def _write_page(path: Path, payload: dict) -> None:
    # Write to a temp file and rename so a crash never leaves a partial page
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload))
    os.replace(tmp, path)


@task(
    name="fetch_page",
    retries=5,
    retry_delay_seconds=exponential_backoff(backoff_factor=10),
    retry_jitter_factor=0.5,
    retry_condition_fn=_is_transient,
)
def fetch_page(url: str) -> tuple[list, str | None]:
    """GET one page; return (body, next-page URL). Sleeps on rate limits."""
    logger = get_run_logger()
    odometer.tick()  # every attempt counts against the quota, including retries
    try:
        resp = httpx.get(url, headers=_headers(), timeout=30)
    except httpx.TransportError as e:
        raise TransientHTTPError(f"Network error for {url}: {e}") from e

    # Rate limits: honor Retry-After; wait for reset if the primary limit is
    # exhausted; otherwise a secondary limit without Retry-After waits 60s.
    # Any other 403 (e.g. permissions) falls through to raise_for_status.
    if resp.status_code in (403, 429):
        if "Retry-After" in resp.headers:
            wait = int(resp.headers["Retry-After"])
        elif resp.headers.get("X-RateLimit-Remaining") == "0":
            wait = _seconds_until_reset(resp)
        elif "rate limit" in resp.text.lower():
            wait = 60
        else:
            wait = None
        if wait is not None:
            logger.warning(f"Rate limited ({resp.status_code}) on {url}; sleeping {wait}s")
            time.sleep(wait)
            raise TransientHTTPError(f"Rate limited on {url}")
    if resp.status_code >= 500:
        raise TransientHTTPError(f"{resp.status_code} from {url}")
    resp.raise_for_status()  # remaining 4xx are not retried

    remaining = int(resp.headers.get("X-RateLimit-Remaining", RATE_LIMIT_FLOOR + 1))
    if remaining <= RATE_LIMIT_FLOOR:
        wait = _seconds_until_reset(resp)
        logger.warning(f"{remaining} requests left; sleeping {wait}s until reset")
        time.sleep(wait)

    try:
        data = resp.json()
    except ValueError as e:
        raise TransientHTTPError(f"Unparseable body from {url}") from e
    return data, resp.links.get("next", {}).get("url")


@task(name="prepare_raw_dir")
def prepare_raw_dir(repos: list[str]) -> tuple[str, dict]:
    """Return (batch ID, watermarks) for this run's landing files.

    Landed files are never deleted. If the last batch was fully loaded (or
    none exists), start a new batch and fix its watermarks from _load_state;
    otherwise resume the unfinished one with the watermarks it started with.
    """
    logger = get_run_logger()
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    loaded, current = RAW_DIR / "_LOADED", RAW_DIR / "_BATCH"
    state = None
    if current.exists() and not loaded.exists():
        try:
            state = json.loads(current.read_text())
        except ValueError:
            logger.warning("_BATCH is not in the current format; starting a new batch")

    if state:
        logger.info(f"No _LOADED marker; resuming batch {state['batch']} with pages already on disk")
    else:
        state = {"batch": datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), "since": {}}
        loaded.unlink(missing_ok=True)
        logger.info(f"Starting new batch {state['batch']}; earlier files are kept")

    # Repos added since the batch started get watermarks now
    for repo in repos:
        if repo not in state["since"]:
            state["since"][repo] = {ep: get_since(repo, ep) for ep in ("commits", "pulls")}
        logger.info(f"{repo} since: {state['since'][repo]}")
    _write_page(current, state)
    return state["batch"], state["since"]


def get_since(repo: str, endpoint: str) -> str:
    """Return the _load_state watermark for repo/endpoint, or WINDOW_START."""
    if not DB_PATH.exists():
        return WINDOW_START
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        try:
            row = con.execute(
                "SELECT max_updated_at FROM _load_state WHERE repo = ? AND endpoint = ?",
                [repo, endpoint],
            ).fetchone()
        except duckdb.CatalogException:  # _load_state not created yet
            row = None
    return row[0].strftime("%Y-%m-%dT%H:%M:%SZ") if row and row[0] else WINDOW_START


def _land_pages(repo: str, endpoint: str, url: str, batch: str, prefix: str = "page",
                stop=None, meta: dict | None = None) -> tuple[list, int, int]:
    """Fetch every page from url into data/raw/<owner>__<repo>/<endpoint>/<batch>_*.json.

    Pages already on disk are read back instead of fetched. If stop(data) is
    true for a page, pagination ends after it. Returns (records, pages, skipped).
    """
    owner, name = repo.split("/")
    out_dir = RAW_DIR / f"{owner}__{name}" / endpoint
    out_dir.mkdir(parents=True, exist_ok=True)

    records, page, skipped = [], 1, 0
    while url:
        path = out_dir / f"{batch}_{prefix}_{page:04d}.json"
        landed = _read_page(path)
        if landed:
            data, next_url = landed["data"], landed["next_url"]
            skipped += 1
        else:
            data, next_url = fetch_page(url)
            _write_page(path, {
                "repo": repo,
                "endpoint": endpoint,
                **(meta or {}),
                "url": url,
                "page": page,
                "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "next_url": next_url,
                "data": data,
            })
        records.extend(data)
        url = None if stop and stop(data) else next_url
        page += 1
    return records, page - 1, skipped


@task(name="extract_commits", task_run_name="commits-{repo}")
def extract_commits(repo: str, since: str, batch: str) -> int:
    """Land every page of commits since the watermark; return the record count."""
    url = f"{API}/repos/{repo}/commits?since={since}&per_page={PER_PAGE}"
    records, pages, skipped = _land_pages(repo, "commits", url, batch)
    get_run_logger().info(f"{repo} commits: {len(records)} records, {pages} pages ({skipped} already on disk)")
    return len(records)


@task(name="extract_pulls", task_run_name="pulls-{repo}")
def extract_pulls(repo: str, since: str, batch: str) -> list[int]:
    """Land PR pages back to the watermark; return PR numbers that need reviews.

    The endpoint has no date filter, so sort by updated desc and stop after
    the first page whose oldest PR was last updated before `since`.
    """
    url = f"{API}/repos/{repo}/pulls?state=all&sort=updated&direction=desc&per_page={PER_PAGE}"
    records, pages, skipped = _land_pages(
        repo, "pulls", url, batch, stop=lambda data: not data or data[-1]["updated_at"] < since
    )
    # Reviews are needed for PRs created in the window and touched since the watermark
    numbers = [
        pr["number"] for pr in records
        if pr["created_at"] >= WINDOW_START and pr["updated_at"] >= since
    ]
    get_run_logger().info(
        f"{repo} pulls: {len(records)} records, {pages} pages ({skipped} already on disk); "
        f"{len(numbers)} PRs need reviews"
    )
    return numbers


@task(name="extract_pr_reviews", task_run_name="reviews-{repo}-pr{number}")
def extract_pr_reviews(repo: str, number: int, batch: str) -> tuple[int, int, int]:
    """Land one PR's reviews as reviews/<batch>_pr_<number>_0001.json, etc."""
    url = f"{API}/repos/{repo}/pulls/{number}/reviews?per_page={PER_PAGE}"
    records, pages, skipped = _land_pages(
        repo, "reviews", url, batch, prefix=f"pr_{number}", meta={"pr_number": number}
    )
    get_run_logger().info(
        f"{repo} PR #{number}: {len(records)} reviews, {pages} pages ({skipped} already on disk)"
    )
    return len(records), pages, skipped


@task(name="extract_reviews", task_run_name="reviews-{repo}")
def extract_reviews(repo: str, numbers: list[int], batch: str) -> int:
    """Map extract_pr_reviews over the PRs (on the flow's shared thread pool)."""
    logger = get_run_logger()
    logger.info(f"{repo} reviews: fetching for {len(numbers)} PRs")
    futures = extract_pr_reviews.map(unmapped(repo), numbers, unmapped(batch))
    total = pages = skipped = 0
    for i, future in enumerate(as_completed(futures), 1):
        n_records, n_pages, n_skipped = future.result()
        total, pages, skipped = total + n_records, pages + n_pages, skipped + n_skipped
        if i % 500 == 0:
            logger.info(f"{repo} reviews: {i}/{len(numbers)} PRs done")
    logger.info(
        f"{repo} reviews: {total} records across {len(numbers)} PRs, "
        f"{pages} pages ({skipped} already on disk)"
    )
    return total


@task(name="extract_releases", task_run_name="releases-{repo}")
def extract_releases(repo: str, batch: str) -> int:
    """Land every page of releases (small enough to fetch in full)."""
    url = f"{API}/repos/{repo}/releases?per_page={PER_PAGE}"
    records, pages, skipped = _land_pages(repo, "releases", url, batch)
    get_run_logger().info(f"{repo} releases: {len(records)} records, {pages} pages ({skipped} already on disk)")
    return len(records)


def _table_counts(con) -> dict[str, int]:
    return {
        table: con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        for table, *_ in RAW_TABLES.values()
    }


@task(name="load_raw")
def load_raw() -> dict[str, int]:
    """Upsert every landed page into the raw_* tables; return row counts per table.

    Each page's data array is unnested to one row per record, deduplicated on
    (repo, id) keeping the newest fetch, and upserted with INSERT OR REPLACE.
    _load_state and the _LOADED marker are written only after all tables load.
    """
    logger = get_run_logger()
    with duckdb.connect(str(DB_PATH)) as con:
        for table, _, id_type, _ in RAW_TABLES.values():
            con.execute(f"""
                CREATE TABLE IF NOT EXISTS {table} (
                    repo VARCHAR, id {id_type}, updated_at TIMESTAMP, fetched_at TIMESTAMP,
                    source_file VARCHAR, payload JSON, PRIMARY KEY (repo, id))
            """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS _load_state (
                repo VARCHAR, endpoint VARCHAR, max_updated_at TIMESTAMP, loaded_at TIMESTAMP,
                PRIMARY KEY (repo, endpoint))
        """)
        before = _table_counts(con)

        con.begin()
        try:
            for endpoint, (table, id_expr, id_type, updated_expr) in RAW_TABLES.items():
                pattern = RAW_DIR / "*" / endpoint / "*.json"
                if not list(RAW_DIR.glob(f"*/{endpoint}/*.json")):
                    logger.info(f"{table}: no landed files")
                    continue
                n = con.execute(f"""
                    INSERT OR REPLACE INTO {table}
                    SELECT repo, ({id_expr})::{id_type} AS id, ({updated_expr})::TIMESTAMP,
                           fetched_at, filename, rec
                    FROM (
                        SELECT repo, fetched_at, filename, unnest(data) AS rec
                        FROM read_json('{pattern}', filename = true,
                            columns = {{repo: 'VARCHAR', fetched_at: 'TIMESTAMP', data: 'JSON[]'}})
                    )
                    QUALIFY row_number() OVER (PARTITION BY repo, id ORDER BY fetched_at DESC) = 1
                """).fetchone()[0]
                logger.info(f"{table}: upserted {n} records from landed files")

            for endpoint, (table, *_) in RAW_TABLES.items():
                con.execute(f"""
                    INSERT OR REPLACE INTO _load_state
                    SELECT repo, ?, max(updated_at), current_timestamp AT TIME ZONE 'UTC'
                    FROM {table} GROUP BY repo
                """, [endpoint])
            con.commit()
        except Exception:
            con.rollback()
            raise

        after = _table_counts(con)
    for table in after:
        logger.info(f"{table}: {before[table]} rows before load, {after[table]} after")
    (RAW_DIR / "_LOADED").touch()
    logger.info("All landed files loaded; wrote data/raw/_LOADED")
    return after


@task(name="dbt_build", log_prints=True)
def dbt_build():
    """Run `dbt build` (models + tests); raises if any model or test fails."""
    runner = PrefectDbtRunner(
        settings=PrefectDbtSettings(
            project_dir=str(DBT_DIR),
            profiles_dir=str(DBT_DIR),
        )
    )
    return runner.invoke(["build"])


# Raw table -> (staging model, rows staging drops by design) for Task 4
STAGING = {
    "raw_commits": ("stg_commits", None),
    "raw_pull_requests": ("stg_pull_requests", None),
    "raw_pr_reviews": ("stg_pr_reviews", "payload->>'state' = 'PENDING'"),
    "raw_releases": ("stg_releases", "(payload->>'draft')::boolean"),
}
# Outlier cutoffs (Tukey fences, per repo). Merge times span five orders of
# magnitude, so their fence is taken on log10(hours); weekly counts use raw values.
MERGE_FENCE_K = 1.5
COMMIT_FENCE_K = 3.0


class ValidationError(Exception):
    """One or more Task 4 checks failed."""


def _check_completeness(con, repos: list[str]) -> list[str]:
    """Reconcile landed files -> raw tables -> staging models; return failures."""
    logger = get_run_logger()
    failures = []

    # 1. Every distinct (repo, id) in data/raw/ is in its raw table
    for endpoint, (table, id_expr, id_type, _) in RAW_TABLES.items():
        pattern = RAW_DIR / "*" / endpoint / "*.json"
        rows = con.execute(f"""
            WITH landed AS (
                SELECT repo, ({id_expr})::{id_type} AS id
                FROM (
                    SELECT repo, unnest(data) AS rec
                    FROM read_json('{pattern}',
                        columns = {{repo: 'VARCHAR', data: 'JSON[]'}})
                )
            ),
            files AS (SELECT repo, count(*) AS records, count(DISTINCT id) AS distinct_ids
                      FROM landed GROUP BY repo),
            raw AS (SELECT repo, count(*) AS raw_rows FROM {table} GROUP BY repo),
            missing AS (SELECT repo, count(*) AS missing
                        FROM (SELECT DISTINCT repo, id FROM landed
                              EXCEPT SELECT repo, id FROM {table}) GROUP BY repo)
            SELECT repo, f.records, f.distinct_ids, coalesce(r.raw_rows, 0),
                   coalesce(m.missing, 0)
            FROM files f LEFT JOIN raw r USING (repo) LEFT JOIN missing m USING (repo)
            ORDER BY repo
        """).fetchall()
        for repo, records, distinct_ids, raw_rows, missing in rows:
            logger.info(
                f"{repo} {endpoint}: {records} landed records, {distinct_ids} distinct ids, "
                f"{raw_rows} rows in {table}, {missing} missing"
            )
            if missing:
                failures.append(f"{repo} {endpoint}: {missing} landed records not in {table}")
            elif raw_rows != distinct_ids:
                # Files are never deleted, so raw rows without a file mean lost landing data
                logger.warning(f"{repo} {table} has {raw_rows - distinct_ids} rows with no landed file")
        for repo in set(repos) - {r[0] for r in rows}:
            failures.append(f"{repo} {endpoint}: no landed records")

    # 2. Raw row count matches staging, after the rows staging drops on purpose
    for table, (model, dropped) in STAGING.items():
        rows = con.execute(f"""
            WITH raw AS (
                SELECT repo, count(*) AS raw_rows,
                       count(*) FILTER (WHERE {dropped or 'false'}) AS dropped
                FROM {table} GROUP BY repo
            ),
            stg AS (SELECT repo, count(*) AS stg_rows FROM {model} GROUP BY repo)
            SELECT repo, raw_rows, dropped, coalesce(stg_rows, 0)
            FROM raw LEFT JOIN stg USING (repo) ORDER BY repo
        """).fetchall()
        for repo, raw_rows, n_dropped, stg_rows in rows:
            note = f" ({n_dropped} dropped: {dropped})" if dropped else ""
            logger.info(f"{repo}: {table} {raw_rows} rows -> {model} {stg_rows} rows{note}")
            if raw_rows - n_dropped != stg_rows:
                failures.append(
                    f"{repo}: {table} has {raw_rows} rows ({n_dropped} dropped by design) "
                    f"but {model} has {stg_rows}"
                )

    # 3. Commits in every complete month of the window
    empty = con.execute("""
        SELECT repo, strftime(month, '%Y-%m') FROM mart_repo_monthly
        WHERE NOT is_partial_month AND commits = 0 ORDER BY repo, month
    """).fetchall()
    months = con.execute(
        "SELECT count(DISTINCT month) FROM mart_repo_monthly WHERE NOT is_partial_month"
    ).fetchone()[0]
    for repo, month in empty:
        failures.append(f"{repo}: no commits in {month}")
    logger.info(f"Monthly commits: {len(empty)} empty repo-months across {months} complete months")
    return failures


def _flag_outliers(con, repos: list[str]) -> None:
    """Log merge times and commit weeks beyond the per-repo Tukey fences.

    Flagged records are kept, not capped or dropped: they are real events
    (long-lived PRs that eventually merged, release-time commit bursts), and
    the medians and percentiles used downstream are robust to them.
    """
    logger = get_run_logger()

    merges = con.execute(f"""
        WITH fences AS (
            SELECT repo,
                   quantile_cont(log10(hours_to_merge), 0.25) AS q1,
                   quantile_cont(log10(hours_to_merge), 0.75) AS q3
            FROM fct_pull_requests WHERE hours_to_merge > 0 GROUP BY repo
        )
        SELECT repo, power(10, q3 + {MERGE_FENCE_K} * (q3 - q1)) AS cutoff_hours,
               pr_number, author_login, created_at::DATE AS created,
               merged_at::DATE AS merged, round(hours_to_merge / 24, 1) AS days_to_merge
        FROM fct_pull_requests JOIN fences USING (repo)
        WHERE hours_to_merge > power(10, q3 + {MERGE_FENCE_K} * (q3 - q1))
        ORDER BY repo, hours_to_merge DESC
    """).df()
    logger.info(
        f"Merge-time outliers: hours_to_merge > 10^(Q3 + {MERGE_FENCE_K}*IQR) of log10(hours), "
        f"per repo. Kept (not capped or dropped): these are real PRs, and the "
        f"median/p90 merge times used downstream are robust to them."
    )
    for repo in repos:
        group = merges[merges.repo == repo]
        if group.empty:
            logger.info(f"{repo}: no PRs above the merge-time cutoff")
            continue
        logger.info(
            f"{repo}: cutoff {group.cutoff_hours.iloc[0] / 24:.0f} days, {len(group)} PRs flagged\n"
            + group.drop(columns=["repo", "cutoff_hours"]).to_string(index=False)
        )

    # Weekly spine over complete weeks of the window, so zero-commit weeks count
    weeks = con.execute(f"""
        WITH run AS (
            SELECT max(fetched_at)::TIMESTAMPTZ AS run_time FROM (
                {" UNION ALL ".join(f"SELECT fetched_at FROM {t}" for t in STAGING)})
        ),
        spine AS (
            SELECT DISTINCT repo, unnest(generate_series(
                date_trunc('week', '{WINDOW_START}'::TIMESTAMPTZ),
                date_trunc('week', run_time) - INTERVAL 1 WEEK,
                INTERVAL 1 WEEK)) AS week
            FROM stg_commits, run
        ),
        weekly AS (
            SELECT s.repo, s.week::DATE AS week, count(c.sha) AS commits,
                   count(c.sha) FILTER (WHERE c.is_bot) AS bot_commits
            FROM spine s
            LEFT JOIN stg_commits c
              ON c.repo = s.repo AND date_trunc('week', c.committed_at) = s.week
            GROUP BY ALL
        ),
        fences AS (
            SELECT repo, quantile_cont(commits, 0.75)
                       + {COMMIT_FENCE_K} * (quantile_cont(commits, 0.75) - quantile_cont(commits, 0.25))
                       AS cutoff,
                   sum(commits) AS window_commits
            FROM weekly GROUP BY repo
        )
        SELECT repo, cutoff, window_commits, week, commits, bot_commits
        FROM weekly JOIN fences USING (repo)
        WHERE commits > cutoff
        ORDER BY repo, week
    """).df()
    logger.info(
        f"Weekly-commit outliers: commits in a week > Q3 + {COMMIT_FENCE_K}*IQR of that repo's "
        f"weekly counts. Kept: bursts are real activity (bot commits shown); "
        f"share of window commits in flagged weeks reported as their effect on commits_per_week."
    )
    for repo in repos:
        group = weeks[weeks.repo == repo]
        if group.empty:
            logger.info(f"{repo}: no weeks above the commit cutoff")
            continue
        share = group.commits.sum() / group.window_commits.iloc[0]
        logger.info(
            f"{repo}: cutoff {group.cutoff.iloc[0]:.1f} commits/week, {len(group)} weeks flagged "
            f"({share:.1%} of window commits)\n"
            + group[["week", "commits", "bot_commits"]].to_string(index=False)
        )


def _describe(con) -> None:
    """Log per-repo median and p90 review/merge times (from the marts) and rates."""
    stats = con.execute("""
        SELECT repo,
               count(*) AS prs,
               median(hours_to_first_review) AS first_review_median_h,
               quantile_cont(hours_to_first_review, 0.9) AS first_review_p90_h,
               count(*) FILTER (WHERE is_merged) AS merged,
               median(hours_to_merge) AS merge_median_h,
               quantile_cont(hours_to_merge, 0.9) AS merge_p90_h
        FROM fct_pull_requests GROUP BY repo
    """).df()
    rates = con.execute(
        "SELECT repo, commits_per_week, releases_per_year FROM mart_health_inputs"
    ).df()
    table = stats.merge(rates, on="repo").set_index("repo").sort_index()
    get_run_logger().info(
        "Descriptive statistics (durations in hours; unreviewed/unmerged PRs excluded "
        "from their duration columns)\n" + table.round(1).T.to_string()
    )


@task(name="validate")
def validate(repos: list[str]) -> None:
    """Task 4: reconcile files -> raw -> staging, flag outliers, describe the data.

    Raises ValidationError listing every failed completeness check.
    """
    logger = get_run_logger()
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        failures = _check_completeness(con, repos)
        _flag_outliers(con, repos)
        _describe(con)
    if failures:
        raise ValidationError(f"{len(failures)} validation checks failed:\n" + "\n".join(failures))
    logger.info("All completeness checks passed")


# One pool for all tasks, so at most 8 GitHub requests are in flight at once
@flow(name="nem2p-package-health", task_runner=ThreadPoolTaskRunner(max_workers=8))
def package_health(repos: list[str] = REPOS) -> None:
    logger = get_run_logger()
    odometer.reset()
    with log_to_file("flow.log"):
        logger.info(f"Starting run for {', '.join(repos)}")
        try:
            # Task 1: Extract
            with log_to_file("1_import.log"):
                batch_id, since = prepare_raw_dir(repos)
                batch = unmapped(batch_id)
                commits = extract_commits.map(repos, [since[r]["commits"] for r in repos], batch)
                releases = extract_releases.map(repos, batch)
                pr_numbers = extract_pulls.map(repos, [since[r]["pulls"] for r in repos], batch)
                reviews = extract_reviews.map(repos, pr_numbers, batch)
                for repo, c, p, r, rel in zip(
                    repos, commits.result(), pr_numbers.result(), reviews.result(), releases.result()
                ):
                    logger.info(f"{repo}: {c} commits, {r} reviews on {len(p)} PRs, {rel} releases")

            # Task 2: Ingest
            with log_to_file("2_ingest.log"):
                load_raw()

            # Task 3: dbt build (dbt writes its own logs/dbt.log)
            dbt_build()

            # Task 4: Validate
            with log_to_file("4_validate.log"):
                validate(repos)

            logger.info("Run complete")
        finally:
            # Record even interrupted runs, since their requests still used quota
            stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            with ODOMETER.open("a") as f:
                f.write(f"{stamp}\t{odometer.count}\n")
            logger.info(f"API odometer: {odometer.count} requests this run")


if __name__ == "__main__":
    package_health()
