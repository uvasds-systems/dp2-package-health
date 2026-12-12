import json
import logging
import os
import textwrap
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import duckdb
import httpx
import matplotlib
matplotlib.use("Agg")  # no display; tasks run in worker threads
import matplotlib.dates as mdates
import matplotlib.patheffects as pe
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns
import yaml
from prefect import flow, task, get_run_logger, unmapped
from prefect.futures import as_completed
from prefect.task_runners import ThreadPoolTaskRunner
from prefect.tasks import exponential_backoff
from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings

GRAPHQL_URL = "https://api.github.com/graphql"
REPOS = ["numpy/numpy", "networkx/networkx", "statsmodels/statsmodels"]
# REPOS = ["networkx/networkx"]
WINDOW_START = "2024-01-01T00:00:00Z"
# WINDOW_START = "2026-01-01T00:00:00Z"
# None runs the window through the present (the README default). A fixed end makes
# runs taken at different times cover the same window: events at or after it are
# excluded and run time becomes this instant. Set here so the GraphQL and REST
# branches can be compared like for like. Extraction still fetches to the present.
WINDOW_END = "2026-11-01T00:00:00Z"
RAW_DIR = Path("data/raw")
# Always open with plain duckdb.connect(DB_PATH): dbt runs in-process and keeps its
# connection open, and DuckDB rejects a second connection with different settings
# (e.g. read_only=True) to the same file.
DB_PATH = Path("packages.duckdb")
LOG_DIR = Path("logs")
DBT_DIR = Path(__file__).parent  # dbt_project.yml and profiles.yml live at the repo root
ODOMETER = Path("odometer.txt")
HEALTH_MODEL = Path(__file__).parent / "health_model.yml"
# Nodes per GraphQL page (max 100). PR pages are smaller because each PR also
# carries its first NESTED_REVIEWS reviews; PRs with more get follow-up pages.
PAGE_SIZE = {"commits": 100, "pulls": 50, "reviews": 100, "releases": 100}
NESTED_REVIEWS = 50
S3_BUCKET = "uvasds-systems"
S3_PREFIX = "ds3022/dp2/nem2p/graphql/"
RATE_LIMIT_FLOOR = 50  # pause before the hourly point budget reaches zero
# Commits are fetched from this far before the watermark: history(since:) filters on
# commit date, and branch commits keep their own date when merged later.
# shortcut: branches merged more than 30 days after their commits are still missed; lengthen if that matters
COMMIT_LOOKBACK = timedelta(days=30)

# Endpoint -> (raw table, natural key, key type, updated_at source) for Task 2.
# Each expression reads one GraphQL node, `rec`.
RAW_TABLES = {
    "commits": ("raw_commits", "rec->>'oid'", "VARCHAR", "rec->>'committedDate'"),
    "pulls": ("raw_pull_requests", "rec->>'number'", "BIGINT", "rec->>'updatedAt'"),
    "reviews": ("raw_pr_reviews", "rec->>'databaseId'", "BIGINT", "rec->>'submittedAt'"),
    "releases": ("raw_releases", "rec->>'databaseId'", "BIGINT", "rec->>'updatedAt'"),
}

# Endpoint -> [(landing folder, SQL yielding repo, fetched_at, filename, rec)].
# {files} is replaced with a read_json over that folder's pages. Reviews come
# from two places: page 1 nested in each PR (kept only for PRs created in the
# window, as REST fetched them) and follow-up pages for PRs with more reviews.
# PR records drop the nested reviews, which live in raw_pr_reviews instead.
_PR_NODES = """SELECT repo, fetched_at, filename,
                   unnest((data->'repository'->'pullRequests'->'nodes')::JSON[]) AS pr
               FROM {files}"""
LANDED = {
    "commits": [("commits", """
        SELECT repo, fetched_at, filename,
               unnest((data->'repository'->'defaultBranchRef'->'target'->'history'->'nodes')::JSON[]) AS rec
        FROM {files}""")],
    "pulls": [("pulls", f"""
        SELECT repo, fetched_at, filename, json_merge_patch(pr, '{{"reviews": null}}') AS rec
        FROM ({_PR_NODES})""")],
    "reviews": [
        ("pulls", f"""
        SELECT repo, fetched_at, filename, unnest((pr->'reviews'->'nodes')::JSON[]) AS rec
        FROM ({_PR_NODES}) WHERE (pr->>'createdAt') >= '{WINDOW_START}'"""),
        ("reviews", """
        SELECT repo, fetched_at, filename,
               unnest((data->'repository'->'pullRequest'->'reviews'->'nodes')::JSON[]) AS rec
        FROM {files}"""),
    ],
    "releases": [("releases", """
        SELECT repo, fetched_at, filename,
               unnest((data->'repository'->'releases'->'nodes')::JSON[]) AS rec
        FROM {files}""")],
}


def _landed_records(endpoint: str) -> str | None:
    """SQL for one row per landed record: repo, id, updated_at, fetched_at, filename, rec.

    Shared by Task 2 (load) and Task 4 (completeness). None if nothing is landed.
    """
    _, id_expr, id_type, updated_expr = RAW_TABLES[endpoint]
    parts = []
    for folder, sql in LANDED[endpoint]:
        if any(RAW_DIR.glob(f"*/{folder}/*.json")):
            files = (f"read_json('{RAW_DIR / '*' / folder / '*.json'}', filename = true, "
                     "columns = {repo: 'VARCHAR', fetched_at: 'TIMESTAMP', data: 'JSON'})")
            parts.append(sql.replace("{files}", files))
    if not parts:
        return None
    return f"""
        SELECT repo, ({id_expr})::{id_type} AS id, ({updated_expr})::TIMESTAMP AS updated_at,
               fetched_at, filename, rec
        FROM ({" UNION ALL ".join(parts)})"""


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
    """Thread-safe count of GitHub GraphQL requests and points spent in one flow run."""

    def __init__(self):
        self._lock = threading.Lock()
        self.count = self.points = 0

    def tick(self) -> None:
        with self._lock:
            self.count += 1

    def add_points(self, cost: int) -> None:
        with self._lock:
            self.points += cost

    def reset(self) -> None:
        with self._lock:
            self.count = self.points = 0


odometer = Odometer()


class TransientHTTPError(Exception):
    """A GitHub error worth retrying (rate limit, 5xx, network, bad body)."""


class GraphQLError(Exception):
    """A GraphQL error that retrying will not fix (bad query, missing repo, permissions)."""


# Fields kept for each review, shared by the nested (in pulls) and follow-up queries
_REVIEW_FIELDS = """
            id databaseId state submittedAt createdAt authorAssociation url
            author { login __typename }
            pullRequest { number }
"""

# One query per landing folder. Every query takes $owner, $name, $first and $cursor
# and asks for rateLimit so each response reports its cost and the remaining budget.
QUERIES = {
    "commits": """
query($owner: String!, $name: String!, $since: GitTimestamp!, $first: Int!, $cursor: String) {
  rateLimit { cost remaining resetAt }
  repository(owner: $owner, name: $name) {
    defaultBranchRef { target { ... on Commit {
      history(since: $since, first: $first, after: $cursor) {
        pageInfo { hasNextPage endCursor }
        nodes {
          oid url messageHeadline authoredDate committedDate
          parents { totalCount }
          author { name email date user { login } }
          committer { name email date user { login } }
        }
      }
    } } }
  }
}""",
    "pulls": """
query($owner: String!, $name: String!, $reviews: Int!, $first: Int!, $cursor: String) {
  rateLimit { cost remaining resetAt }
  repository(owner: $owner, name: $name) {
    pullRequests(first: $first, after: $cursor, orderBy: {field: UPDATED_AT, direction: DESC}) {
      pageInfo { hasNextPage endCursor }
      nodes {
        id databaseId number title url state isDraft authorAssociation
        createdAt updatedAt closedAt mergedAt
        author { login __typename }
        reviews(first: $reviews) {
          totalCount
          pageInfo { hasNextPage endCursor }
          nodes { %s }
        }
      }
    }
  }
}""" % _REVIEW_FIELDS,
    "reviews": """
query($owner: String!, $name: String!, $number: Int!, $first: Int!, $cursor: String) {
  rateLimit { cost remaining resetAt }
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      reviews(first: $first, after: $cursor) {
        pageInfo { hasNextPage endCursor }
        nodes { %s }
      }
    }
  }
}""" % _REVIEW_FIELDS,
    "releases": """
query($owner: String!, $name: String!, $first: Int!, $cursor: String) {
  rateLimit { cost remaining resetAt }
  repository(owner: $owner, name: $name) {
    releases(first: $first, after: $cursor, orderBy: {field: CREATED_AT, direction: DESC}) {
      pageInfo { hasNextPage endCursor }
      nodes {
        id databaseId name tagName url isDraft isPrerelease
        createdAt publishedAt updatedAt
        author { login __typename }
      }
    }
  }
}""",
}

# Where each query's paginated connection sits inside the response's `data`
CONNECTIONS = {
    "commits": lambda d: d["repository"]["defaultBranchRef"]["target"]["history"],
    "pulls": lambda d: d["repository"]["pullRequests"],
    "reviews": lambda d: d["repository"]["pullRequest"]["reviews"],
    "releases": lambda d: d["repository"]["releases"],
}


def _headers() -> dict:
    token = os.environ.get("GH_PAT")
    if not token:
        raise RuntimeError("GH_PAT is not set")
    return {"Authorization": f"Bearer {token}"}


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
    name="post_graphql",
    retries=5,
    retry_delay_seconds=exponential_backoff(backoff_factor=10),
    retry_jitter_factor=0.5,
    retry_condition_fn=_is_transient,
)
def post_graphql(endpoint: str, variables: dict) -> dict:
    """POST one GraphQL query; return the response's `data`. Sleeps on rate limits."""
    logger = get_run_logger()
    odometer.tick()  # every attempt counts against the quota, including retries
    where = f"{endpoint} {variables}"
    try:
        resp = httpx.post(
            GRAPHQL_URL, headers=_headers(), timeout=60,
            json={"query": QUERIES[endpoint], "variables": variables},
        )
    except httpx.TransportError as e:
        raise TransientHTTPError(f"Network error for {where}: {e}") from e

    # Secondary limits arrive as 403/429: honor Retry-After, else wait for the
    # reset if the budget is spent, else wait 60s. Other 403s are not retried.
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
            logger.warning(f"Rate limited ({resp.status_code}) on {where}; sleeping {wait}s")
            time.sleep(wait)
            raise TransientHTTPError(f"Rate limited on {where}")
    if resp.status_code >= 500:  # GraphQL also reports query timeouts as 502
        raise TransientHTTPError(f"{resp.status_code} from {where}")
    resp.raise_for_status()  # remaining 4xx (e.g. 401 bad token) are not retried

    try:
        body = resp.json()
    except ValueError as e:
        raise TransientHTTPError(f"Unparseable body from {where}") from e

    # GraphQL errors come back with HTTP 200 in an `errors` array
    errors = body.get("errors") or []
    if any(e.get("type") == "RATE_LIMITED" for e in errors):
        wait = _seconds_until_reset(resp)
        logger.warning(f"Point budget exhausted on {where}; sleeping {wait}s")
        time.sleep(wait)
        raise TransientHTTPError(f"Rate limited on {where}")
    if errors:
        message = "; ".join(e.get("message", "") for e in errors)
        # Untyped errors with no data are server-side failures such as timeouts
        if body.get("data") is None and not any(e.get("type") for e in errors):
            raise TransientHTTPError(f"GraphQL server error for {where}: {message}")
        raise GraphQLError(f"GraphQL error for {where}: {message}")

    data = body["data"]
    rate = data["rateLimit"]
    odometer.add_points(rate["cost"])
    if rate["remaining"] <= RATE_LIMIT_FLOOR:
        reset = datetime.fromisoformat(rate["resetAt"])
        wait = int(max((reset - datetime.now(timezone.utc)).total_seconds(), 0)) + 5
        logger.warning(f"{rate['remaining']} points left; sleeping {wait}s until reset")
        time.sleep(wait)
    return data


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
    """Return the _load_state watermark for repo/endpoint (less COMMIT_LOOKBACK for commits), or WINDOW_START."""
    if not DB_PATH.exists():
        return WINDOW_START
    with duckdb.connect(str(DB_PATH)) as con:
        try:
            row = con.execute(
                "SELECT max_updated_at FROM _load_state WHERE repo = ? AND endpoint = ?",
                [repo, endpoint],
            ).fetchone()
        except duckdb.CatalogException:  # _load_state not created yet
            row = None
    if not (row and row[0]):
        return WINDOW_START
    since = row[0] - COMMIT_LOOKBACK if endpoint == "commits" else row[0]
    return since.strftime("%Y-%m-%dT%H:%M:%SZ")


def _land_pages(repo: str, endpoint: str, variables: dict, batch: str, prefix: str = "page",
                page: int = 1, stop=None, meta: dict | None = None) -> tuple[list, int, int]:
    """Land every page of a GraphQL connection as data/raw/<owner>__<repo>/<endpoint>/<batch>_<prefix>_NNNN.json.

    variables may set a starting "cursor". A page already on disk is read back
    instead of fetched, and its saved next_cursor continues pagination, so a
    resumed run re-requests nothing it already landed. If stop(nodes) is true
    for a page, pagination ends after it. Returns (nodes, pages, skipped).
    """
    owner, name = repo.split("/")
    out_dir = RAW_DIR / f"{owner}__{name}" / endpoint
    out_dir.mkdir(parents=True, exist_ok=True)
    variables = {"owner": owner, "name": name, "first": PAGE_SIZE[endpoint], "cursor": None, **variables}

    nodes, first_page, skipped = [], page, 0
    while True:
        path = out_dir / f"{batch}_{prefix}_{page:04d}.json"
        landed = _read_page(path)
        if landed:
            data, next_cursor = landed["data"], landed["next_cursor"]
            skipped += 1
        else:
            data = post_graphql(endpoint, variables)
            info = CONNECTIONS[endpoint](data)["pageInfo"]
            next_cursor = info["endCursor"] if info["hasNextPage"] else None
            _write_page(path, {
                "repo": repo,
                "endpoint": endpoint,
                **(meta or {}),
                "url": GRAPHQL_URL,
                "query": QUERIES[endpoint],
                "variables": variables,
                "page": page,
                "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "next_cursor": next_cursor,
                "data": data,
            })
        page_nodes = CONNECTIONS[endpoint](data)["nodes"]
        nodes.extend(page_nodes)
        page += 1
        if not next_cursor or (stop and stop(page_nodes)):
            return nodes, page - first_page, skipped
        variables = {**variables, "cursor": next_cursor}


@task(name="extract_commits", task_run_name="commits-{repo}")
def extract_commits(repo: str, since: str, batch: str) -> int:
    """Land every page of default-branch commits since the watermark; return the record count."""
    records, pages, skipped = _land_pages(repo, "commits", {"since": since}, batch)
    get_run_logger().info(f"{repo} commits: {len(records)} records, {pages} pages ({skipped} already on disk)")
    return len(records)


@task(name="extract_pulls", task_run_name="pulls-{repo}")
def extract_pulls(repo: str, since: str, batch: str) -> dict:
    """Land PR pages (with each PR's first reviews nested) back to the watermark.

    The connection has no date filter, so order by UPDATED_AT desc and stop
    after the first page whose oldest PR was last updated before `since`.
    Returns the nested review count and the (number, cursor) of each in-window
    PR whose reviews did not fit on the nested page.
    """
    records, pages, skipped = _land_pages(
        repo, "pulls", {"reviews": NESTED_REVIEWS}, batch,
        stop=lambda nodes: not nodes or nodes[-1]["updatedAt"] < since,
    )
    # Reviews are needed for PRs created in the window and touched since the watermark
    in_window = [pr for pr in records if pr["createdAt"] >= WINDOW_START and pr["updatedAt"] >= since]
    followups = [
        (pr["number"], pr["reviews"]["pageInfo"]["endCursor"])
        for pr in in_window if pr["reviews"]["pageInfo"]["hasNextPage"]
    ]
    nested = sum(len(pr["reviews"]["nodes"]) for pr in in_window)
    get_run_logger().info(
        f"{repo} pulls: {len(records)} records, {pages} pages ({skipped} already on disk); "
        f"{len(in_window)} PRs need reviews, {nested} reviews nested, "
        f"{len(followups)} PRs need more review pages"
    )
    return {"prs": len(in_window), "nested_reviews": nested, "followups": followups}


@task(name="extract_pr_reviews", task_run_name="reviews-{repo}-pr{number}")
def extract_pr_reviews(repo: str, number: int, cursor: str, batch: str) -> tuple[int, int, int]:
    """Land the reviews of one PR that follow its nested first page.

    Files are reviews/<batch>_pr_<number>_0002.json onward; page 1 is nested in the pulls page.
    """
    records, pages, skipped = _land_pages(
        repo, "reviews", {"number": number, "cursor": cursor}, batch,
        prefix=f"pr_{number}", page=2, meta={"pr_number": number},
    )
    get_run_logger().info(
        f"{repo} PR #{number}: {len(records)} more reviews, {pages} pages ({skipped} already on disk)"
    )
    return len(records), pages, skipped


@task(name="extract_reviews", task_run_name="reviews-{repo}")
def extract_reviews(repo: str, pulls: dict, batch: str) -> int:
    """Page the reviews that did not fit inline; return all reviews (nested + follow-up)."""
    logger = get_run_logger()
    followups = pulls["followups"]
    futures = extract_pr_reviews.map(
        unmapped(repo), [n for n, _ in followups], [c for _, c in followups], unmapped(batch)
    )
    extra = pages = skipped = 0
    for future in as_completed(futures):
        n_records, n_pages, n_skipped = future.result()
        extra, pages, skipped = extra + n_records, pages + n_pages, skipped + n_skipped
    total = pulls["nested_reviews"] + extra
    logger.info(
        f"{repo} reviews: {total} records across {pulls['prs']} PRs "
        f"({pulls['nested_reviews']} nested, {extra} from {pages} follow-up pages, {skipped} already on disk)"
    )
    return total


@task(name="extract_releases", task_run_name="releases-{repo}")
def extract_releases(repo: str, batch: str) -> int:
    """Land every page of releases (small enough to fetch in full)."""
    records, pages, skipped = _land_pages(repo, "releases", {}, batch)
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

    Each page's GraphQL connection is unnested to one row per node (see
    LANDED), deduplicated on (repo, id) keeping the newest fetch, and upserted
    with INSERT OR REPLACE. All tables load in one transaction; _load_state and
    the _LOADED marker are written only after every table has loaded.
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
            for endpoint, (table, *_) in RAW_TABLES.items():
                landed = _landed_records(endpoint)
                if landed is None:
                    logger.info(f"{table}: no landed files")
                    continue
                # Ties on fetched_at (same second) go to the later file
                n = con.execute(f"""
                    INSERT OR REPLACE INTO {table}
                    SELECT repo, id, updated_at, fetched_at, filename, rec FROM ({landed})
                    QUALIFY row_number() OVER (
                        PARTITION BY repo, id ORDER BY fetched_at DESC, filename DESC) = 1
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
    # The window comes from main.py so Python and dbt always agree on it
    window = json.dumps({"window_start": WINDOW_START, "window_end": WINDOW_END})
    return runner.invoke(["build", "--vars", window])


def _after_end(ts_expr: str) -> str:
    """SQL true when a raw timestamp falls at or after WINDOW_END (never, if unset)."""
    return f"({ts_expr})::TIMESTAMPTZ >= '{WINDOW_END}'::TIMESTAMPTZ" if WINDOW_END else "false"


# Raw table -> (staging model, rows staging drops by design) for Task 4
STAGING = {
    "raw_commits": ("stg_commits", _after_end("payload->>'authoredDate'")),
    "raw_pull_requests": ("stg_pull_requests", _after_end("payload->>'createdAt'")),
    "raw_pr_reviews": ("stg_pr_reviews",
                       f"(payload->>'state') = 'PENDING' OR {_after_end("payload->>'submittedAt'")}"),
    "raw_releases": ("stg_releases",
                     f"(payload->>'isDraft')::boolean OR {_after_end("payload->>'publishedAt'")}"),
}
# Outlier cutoffs (Tukey fences, per repo). Merge times span five orders of
# magnitude, so their fence is taken on log10(hours); weekly counts use raw values.
MERGE_FENCE_K = 1.5
COMMIT_FENCE_K = 3.0


class ValidationError(Exception):
    """One or more Task 4 checks failed."""


def _report(title: str, body: str) -> None:
    """Log one titled section of the Task 4 report."""
    get_run_logger().info(f"\n{'=' * 78}\n{title}\n{'-' * 78}\n{body}\n")


def _table(df) -> str:
    return df.to_string(index=False)


def _short(repo: str) -> str:
    return repo.split("/")[1]


def _fmt_hours(h: float) -> str:
    """Hours under two days read as hours, longer spans as days."""
    if h != h:  # NaN
        return "-"
    return f"{h:.1f} h" if h < 48 else f"{h / 24:.1f} d"


def _check_completeness(con, repos: list[str]) -> list[str]:
    """Reconcile landed files -> raw tables -> staging models; return failures."""
    failures = []

    # 1. Every distinct (repo, id) in data/raw/ is in its raw table
    rows = []
    for endpoint, (table, *_) in RAW_TABLES.items():
        landed = _landed_records(endpoint)
        if landed is not None:
            rows += con.execute(f"""
            WITH landed AS (SELECT repo, id FROM ({landed})),
            files AS (SELECT repo, count(*) AS records, count(DISTINCT id) AS distinct_ids
                      FROM landed GROUP BY repo),
            raw AS (SELECT repo, count(*) AS raw_rows FROM {table} GROUP BY repo),
            missing AS (SELECT repo, count(*) AS missing
                        FROM (SELECT DISTINCT repo, id FROM landed
                              EXCEPT SELECT repo, id FROM {table}) GROUP BY repo)
            SELECT repo, '{endpoint}', f.records, f.distinct_ids, coalesce(r.raw_rows, 0),
                   coalesce(m.missing, 0)
            FROM files f LEFT JOIN raw r USING (repo) LEFT JOIN missing m USING (repo)
            """).fetchall()
        for repo in set(repos) - {r[0] for r in rows if r[1] == endpoint}:
            failures.append(f"{repo} {endpoint}: no landed records")
    files = pd.DataFrame(rows, columns=["repo", "endpoint", "landed", "distinct", "raw rows", "missing"])
    files = files.sort_values(["repo", "endpoint"])
    # Files are never deleted, so raw rows without a file mean lost landing data
    files["status"] = [
        "FAIL" if m else "WARN" if raw != d else "ok"
        for m, raw, d in zip(files.missing, files["raw rows"], files.distinct)
    ]
    for r in files[files.missing > 0].itertuples():
        failures.append(f"{r.repo} {r.endpoint}: {r.missing} landed records not in raw table")
    files["repo"] = files.repo.map(_short)
    _report(
        "1. Landed files -> raw tables",
        "Every distinct (repo, id) in data/raw/ must be in its raw table. 'landed' counts\n"
        "records across all pages (a record re-fetched in a later batch appears twice);\n"
        "'distinct' must equal 'raw rows' with 0 missing. WARN = raw rows with no file.\n\n"
        + _table(files),
    )

    # 2. Raw row count matches staging, after the rows staging drops on purpose
    rows = []
    for table, (model, dropped) in STAGING.items():
        rows += con.execute(f"""
            WITH raw AS (
                SELECT repo, count(*) AS raw_rows,
                       count(*) FILTER (WHERE {dropped or 'false'}) AS dropped
                FROM {table} GROUP BY repo
            ),
            stg AS (SELECT repo, count(*) AS stg_rows FROM {model} GROUP BY repo)
            SELECT repo, '{model}', raw_rows, dropped, coalesce(stg_rows, 0)
            FROM raw LEFT JOIN stg USING (repo)
        """).fetchall()
    stg = pd.DataFrame(rows, columns=["repo", "model", "raw rows", "dropped", "staging rows"])
    stg = stg.sort_values(["repo", "model"])
    stg["status"] = ["ok" if r - d == s else "FAIL"
                     for r, d, s in zip(stg["raw rows"], stg.dropped, stg["staging rows"])]
    for r in stg[stg.status == "FAIL"].itertuples():
        failures.append(f"{r.repo} {r.model}: raw - dropped != staging rows")
    stg["repo"] = stg.repo.map(_short)
    _report(
        "2. Raw tables -> staging models",
        "raw rows - dropped must equal staging rows. Staging drops PENDING reviews,\n"
        f"draft releases and records dated at or after the window end ({WINDOW_END or 'none'})\n"
        "by design; nothing else.\n\n" + _table(stg),
    )

    # 3. Commits in every complete month of the window
    monthly = con.execute("""
        SELECT repo, count(*) AS "complete months",
               count(*) FILTER (WHERE commits > 0) AS "months with commits",
               min(commits) AS "fewest commits", median(commits) AS "median commits"
        FROM mart_repo_monthly WHERE NOT is_partial_month
        GROUP BY repo ORDER BY repo
    """).df()
    empty = con.execute("""
        SELECT repo, strftime(month, '%Y-%m') FROM mart_repo_monthly
        WHERE NOT is_partial_month AND commits = 0 ORDER BY repo, month
    """).fetchall()
    failures += [f"{repo}: no commits in {month}" for repo, month in empty]
    monthly["status"] = ["ok" if c == m else "FAIL"
                         for c, m in zip(monthly["months with commits"], monthly["complete months"])]
    monthly["repo"] = monthly.repo.map(_short)
    _report(
        "3. Commits in every complete month",
        "Every repo needs at least one commit in each complete month since 2024-01\n"
        "(the current, partial month is exempt).\n\n" + _table(monthly),
    )
    return failures


def _flag_outliers(con) -> None:
    """Log merge times and commit weeks beyond the per-repo Tukey fences.

    Flagged records are kept, not capped or dropped: they are real events
    (long-lived PRs that eventually merged, release-time commit bursts), and
    the medians and percentiles used downstream are robust to them.
    """
    merges = con.execute("""
        SELECT repo, pr_number, author_login, created_at::DATE AS created,
               merged_at::DATE AS merged, hours_to_merge
        FROM fct_pull_requests WHERE hours_to_merge > 0
        ORDER BY repo, hours_to_merge DESC
    """).df()
    rows, flagged = [], []
    for repo, g in merges.groupby("repo"):
        q1, q3 = np.log10(g.hours_to_merge).quantile([0.25, 0.75])
        cutoff = 10 ** (q3 + MERGE_FENCE_K * (q3 - q1))
        hits = g[g.hours_to_merge > cutoff]
        rows.append({"repo": _short(repo), "merged PRs": len(g),
                     "cutoff": _fmt_hours(cutoff), "flagged": len(hits)})
        flagged.append(hits.assign(repo=_short(repo)))
    flagged = pd.concat(flagged)
    flagged = pd.DataFrame({
        "repo": flagged.repo, "PR": flagged.pr_number, "author": flagged.author_login,
        "created": flagged.created, "merged": flagged.merged,
        "time to merge": flagged.hours_to_merge.map(_fmt_hours),
    })
    _report(
        "4. Outliers: time to merge",
        f"Rule: per repo, flag hours_to_merge > 10^(Q3 + {MERGE_FENCE_K} x IQR) of log10(hours).\n"
        "Log scale because merge times span minutes to years.\n"
        "Decision: KEEP. These are real PRs that merged after long review; the medians\n"
        "and p90s used downstream are robust to them.\n\n"
        + _table(pd.DataFrame(rows))
        + ("\n\nFlagged PRs (longest first):\n" + _table(flagged) if len(flagged) else ""),
    )

    # Weekly spine over complete weeks of the window, so zero-commit weeks count
    run_time = (f"SELECT '{WINDOW_END}'::TIMESTAMPTZ AS run_time" if WINDOW_END else
                "SELECT max(fetched_at)::TIMESTAMPTZ AS run_time FROM ("
                + " UNION ALL ".join(f"SELECT fetched_at FROM {t}" for t in STAGING) + ")")
    weekly = con.execute(f"""
        WITH run AS ({run_time}),
        spine AS (
            SELECT DISTINCT repo, unnest(generate_series(
                date_trunc('week', '{WINDOW_START}'::TIMESTAMPTZ),
                date_trunc('week', run_time) - INTERVAL 1 WEEK,
                INTERVAL 1 WEEK)) AS week
            FROM stg_commits, run
        )
        SELECT s.repo, s.week::DATE AS week, count(c.sha) AS commits,
               count(c.sha) FILTER (WHERE c.is_bot) AS bot_commits
        FROM spine s
        LEFT JOIN stg_commits c
          ON c.repo = s.repo AND date_trunc('week', c.committed_at) = s.week
        GROUP BY ALL ORDER BY s.repo, week
    """).df()
    rows, flagged = [], []
    for repo, g in weekly.groupby("repo"):
        q1, q3 = g.commits.quantile([0.25, 0.75])
        cutoff = q3 + COMMIT_FENCE_K * (q3 - q1)
        hits = g[g.commits > cutoff]
        rows.append({
            "repo": _short(repo), "weeks": len(g), "median/week": g.commits.median(),
            "cutoff": cutoff, "flagged": len(hits),
            "share of commits": f"{hits.commits.sum() / g.commits.sum():.1%}",
        })
        flagged.append(hits.assign(repo=_short(repo)))
    flagged = pd.concat(flagged)[["repo", "week", "commits", "bot_commits"]]
    _report(
        "5. Outliers: commits per week",
        f"Rule: per repo, flag weeks with commits > Q3 + {COMMIT_FENCE_K} x IQR of weekly counts\n"
        "(complete weeks since 2024-01-01, zero-commit weeks included).\n"
        "Decision: KEEP. Bursts are real activity (bot commits shown below); 'share of\n"
        "commits' is how much of commits_per_week the flagged weeks account for.\n\n"
        + _table(pd.DataFrame(rows).round(1))
        + ("\n\nFlagged weeks:\n" + _table(flagged) if len(flagged) else ""),
    )


def _describe(con) -> None:
    """Log per-repo median and p90 review/merge times (from the marts) and rates."""
    stats = con.execute("""
        SELECT p.repo,
               count(*) AS prs,
               count(hours_to_first_review) AS reviewed,
               median(hours_to_first_review) AS review_median,
               quantile_cont(hours_to_first_review, 0.9) AS review_p90,
               count(*) FILTER (WHERE is_merged) AS merged,
               median(hours_to_merge) AS merge_median,
               quantile_cont(hours_to_merge, 0.9) AS merge_p90,
               any_value(h.commits_per_week) AS commits_per_week,
               any_value(h.releases_per_year) AS releases_per_year
        FROM fct_pull_requests p JOIN mart_health_inputs h USING (repo)
        GROUP BY p.repo ORDER BY p.repo
    """).df()
    stats = stats.set_index(stats.repo.map(_short))
    table = pd.DataFrame({
        "PRs opened (since 2024-01)": stats.prs,
        "PRs reviewed": stats.reviewed,
        "Time to first review: median": stats.review_median.map(_fmt_hours),
        "Time to first review: p90": stats.review_p90.map(_fmt_hours),
        "PRs merged": stats.merged,
        "Time to merge: median": stats.merge_median.map(_fmt_hours),
        "Time to merge: p90": stats.merge_p90.map(_fmt_hours),
        "Commits per week": stats.commits_per_week.round(1),
        "Releases per year": stats.releases_per_year.round(1),
    }).T
    _report(
        "6. Descriptive statistics",
        "Durations read from fct_pull_requests (h = hours, d = days). Never-reviewed and\n"
        "unmerged PRs are excluded from the review and merge times respectively.\n\n"
        + table.to_string(),
    )


@task(name="validate")
def validate(repos: list[str]) -> None:
    """Task 4: reconcile files -> raw -> staging, flag outliers, describe the data.

    Raises ValidationError listing every failed completeness check.
    """
    with duckdb.connect(str(DB_PATH)) as con:
        failures = _check_completeness(con, repos)
        _flag_outliers(con)
        _describe(con)
    if failures:
        _report("RESULT: FAIL", "\n".join(failures))
        raise ValidationError(f"{len(failures)} validation checks failed:\n" + "\n".join(failures))
    _report("RESULT: PASS", "All completeness checks passed (sections 1-3).")


# Plain-language importance levels in health_model.yml -> numeric weights
IMPORTANCE = {"essential": 4, "important": 3, "helpful": 2, "minor": 1, "ignore": 0}


def _load_health_model(columns: list[str]) -> pd.DataFrame:
    """Read health_model.yml into one row per metric with its final weight.

    A metric's weight = dimension weight x its weight within the dimension,
    so all weights sum to 1. Raises ValueError on unknown words or metrics.
    """
    spec = yaml.safe_load(HEALTH_MODEL.read_text())["dimensions"]
    rows = []
    for dim, d in spec.items():
        for metric, m in d["metrics"].items():
            if metric not in columns:
                raise ValueError(f"{metric} ({dim}) is not a column of mart_health_inputs")
            if m["healthier"] not in ("higher", "lower"):
                raise ValueError(f"{metric}: healthier must be 'higher' or 'lower'")
            for level in (d["importance"], m["importance"]):
                if level not in IMPORTANCE:
                    raise ValueError(f"{dim}/{metric}: unknown importance '{level}'")
            rows.append({"dimension": dim, "dim_importance": d["importance"], "metric": metric,
                         "importance": m["importance"], "healthier": m["healthier"]})
    model = pd.DataFrame(rows)
    dim_level = model.drop_duplicates("dimension").set_index("dimension").dim_importance.map(IMPORTANCE)
    model["dim_weight"] = model.dimension.map(dim_level / dim_level.sum())
    level = model.importance.map(IMPORTANCE)
    model["weight"] = model.dim_weight * level / level.groupby(model.dimension).transform("sum")
    return model


def _minmax(values: pd.Series, healthier: str) -> pd.Series:
    """Scale to 0-1 with 1 = healthiest repo on this metric; ties score 0.5."""
    span = values.max() - values.min()
    if not span:
        return pd.Series(0.5, index=values.index)
    scaled = (values - values.min()) / span
    return scaled if healthier == "higher" else 1 - scaled


def _rank(scores: pd.DataFrame, weights: pd.Series) -> pd.Series:
    """Composite 0-100 score per repo: weighted sum of metric scores."""
    return (scores[weights.index] * weights).sum(axis=1) * 100


@task(name="model_health")
def model_health() -> pd.DataFrame:
    """Task 5: score and rank repos from mart_health_inputs using health_model.yml.

    Metrics are min-max scaled across the repos (direction-aware), combined
    into per-dimension subscores, then into a weighted 0-100 composite.
    The ranking is logged and written to the health_ranking table.
    """
    with duckdb.connect(str(DB_PATH)) as con:
        inputs = con.execute("SELECT * FROM mart_health_inputs").df().set_index("repo")
        model = _load_health_model(list(inputs.columns))
        # pandas skips NaN when summing, which would silently score a missing metric as 0
        missing = inputs[model.metric].isna()
        if missing.any().any():
            raise ValueError(f"mart_health_inputs has empty scored metrics:\n{missing.to_string()}")

        scores = pd.DataFrame({
            r.metric: _minmax(inputs[r.metric], r.healthier) for r in model.itertuples()
        })
        weights = model.set_index("metric").weight
        # Dimension subscore (0-100): weighted mean of its metric scores
        subscores = pd.DataFrame({
            dim: _rank(scores, g.set_index("metric").weight / g.weight.sum())
            for dim, g in model.groupby("dimension", sort=False)
        })
        ranking = subscores.assign(score=_rank(scores, weights))
        ranking = ranking.sort_values("score", ascending=False)
        ranking.insert(0, "rank", range(1, len(ranking) + 1))
        # Sensitivity check: same metrics, every metric weighted equally
        equal = _rank(scores, pd.Series(1 / len(weights), index=weights.index))
        ranking["equal_weight_rank"] = equal.rank(ascending=False).astype(int)

        out = ranking.round(1).reset_index()
        con.execute("CREATE OR REPLACE TABLE health_ranking AS SELECT * FROM out")

    weights_table = model.assign(
        weight=(model.weight * 100).round(1).astype(str) + "%",
        dim_weight=(model.dim_weight * 100).round(1).astype(str) + "%",
    )[["dimension", "dim_importance", "dim_weight", "metric", "importance", "healthier", "weight"]]
    _report(
        "Health model: weights (from health_model.yml)",
        "Importance scale: " + ", ".join(f"{k} = {v}" for k, v in IMPORTANCE.items()) + "\n"
        "Metric weight = dimension weight x share of the dimension.\n\n" + _table(weights_table),
    )
    raw = inputs[weights.index].T.round(3)
    raw.columns = raw.columns.map(_short)
    scaled = scores.T.round(2)
    scaled.columns = scaled.columns.map(_short)
    _report(
        "Health model: metric values and scaled scores",
        "Raw values from mart_health_inputs:\n" + raw.to_string()
        + "\n\nScaled 0-1 across the three repos (1 = healthiest on that metric):\n"
        + scaled.to_string(),
    )
    shown = out.assign(repo=out.repo.map(_short))
    _report(
        "HEALTH RANKING (healthiest first; scores 0-100)",
        "Dimension columns are subscores; 'score' is the weighted composite.\n"
        "'equal_weight_rank' is the rank if every metric were weighted equally.\n"
        "Written to table health_ranking.\n\n" + _table(shown),
    )
    return out


PLOT_DIR = Path("plots")
# One fixed color per repo (in flow order), used by every plot
PALETTE = ["#2f6fd0", "#e0632e", "#1a9c6c", "#8b5cf6", "#d97706"]
INK, MUTED, GRID = "#111827", "#6b7280", "#e5e7eb"
# Metric -> (short label, value format, phrase for the ranking notes)
METRIC_TEXT = {
    "pct_reviewed_within_7d": ("reviewed ≤ 7 d", "{:.0%}", "{:.0%} of PRs reviewed within 7 days"),
    "merge_rate_external": ("outside merge rate", "{:.0%}", "{:.0%} of outside PRs merged"),
    "pct_open_stale": ("open PRs stale 180 d+", "{:.0%}", "{:.0%} of open PRs stale 180+ days"),
    "top_author_share": ("top-author share", "{:.0%}", "top author has {:.0%} of merges"),
    "returning_contributor_share": ("returning authors", "{:.0%}", "{:.0%} of authors return"),
    "release_interval_cv": ("release-gap CV", "{:.2f}", "release-gap CV {:.2f}"),
    "contributor_trend_pct": ("author trend", "{:+.1%}/mo", "active authors {:+.1%}/mo"),
}
# mart_repo_monthly column -> (panel title, y-axis label, scale)
TREND_PANELS = {
    "commits": ("Commits", "commits / month", "count"),
    "prs_opened": ("PRs opened", "PRs / month", "count"),
    "prs_merged": ("PRs merged", "PRs / month", "count"),
    "prs_closed_unmerged": ("PRs closed unmerged", "PRs / month", "count"),
    "active_contributors": ("Active PR authors", "authors / month", "count"),
    "merge_ratio": ("Merge ratio", "merged ÷ (merged + closed)", "share"),
    "median_first_review_hours": ("Median time to first review", "time (log scale)", "hours"),
    "median_merge_hours": ("Median time to merge", "time (log scale)", "hours"),
}
HOUR_TICKS = {1: "1 h", 6: "6 h", 24: "1 d", 168: "1 wk", 720: "1 mo", 4380: "6 mo"}


def _style() -> None:
    sns.set_theme(style="whitegrid", rc={
        "font.size": 10, "text.color": INK, "axes.edgecolor": GRID, "axes.labelcolor": MUTED,
        "axes.titlesize": 12.5, "axes.titleweight": "bold", "axes.titlelocation": "left",
        "axes.titlecolor": INK, "axes.spines.top": False, "axes.spines.right": False,
        "axes.spines.left": False, "grid.color": GRID, "xtick.color": MUTED,
        "ytick.color": MUTED, "savefig.dpi": 150, "savefig.facecolor": "white",
    })


def _header(fig, title: str, subtitle: str, y: float = 0.97) -> None:
    fig.text(0.012, y, title, fontsize=18, fontweight="bold", va="top")
    fig.text(0.012, y - 0.045, subtitle, fontsize=10.5, color=MUTED, va="top")


def _hours_axis(ax, axis: str = "y") -> None:
    """Log scale with ticks at familiar durations."""
    getattr(ax, f"set_{axis}scale")("log")
    target = getattr(ax, f"{axis}axis")
    target.set_major_locator(matplotlib.ticker.FixedLocator(list(HOUR_TICKS)))
    target.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: HOUR_TICKS.get(v, "")))
    target.set_minor_locator(matplotlib.ticker.NullLocator())


def _ranked_legend(fig_or_ax, order: list[str], labels: dict, colors: dict, marker: str, **kw):
    handles = [plt.Line2D([], [], color=colors[r], marker=marker, lw=2.5 if marker == "" else 0,
                          markersize=10) for r in order]
    return fig_or_ax.legend(handles, [labels[r] for r in order], frameon=False, **kw)


def _ranking_notes(ranking: pd.DataFrame, inputs: pd.DataFrame, model: pd.DataFrame) -> list[str]:
    """One sentence per repo (where it gains and loses most weighted points) plus one on weights."""
    dim_w = model.drop_duplicates("dimension").set_index("dimension").dim_weight
    # Each dimension is described by its most heavily weighted metric
    lead = model.sort_values("weight", ascending=False).drop_duplicates("dimension").set_index("dimension").metric
    sub = ranking.set_index("repo")[dim_w.index]
    name = lambda dim: dim.replace("_", " ")
    fact = lambda repo, dim: METRIC_TEXT[lead[dim]][2].format(inputs.at[repo, lead[dim]])

    notes = []
    for r in ranking.itertuples():
        gained = (sub.loc[r.repo] * dim_w).sort_values(ascending=False).index[:2]
        lost = ((100 - sub.loc[r.repo]) * dim_w).sort_values(ascending=False).index[0]
        notes.append(
            f"{_short(r.repo)} ({r.score:.1f}): strongest on {name(gained[0])} "
            f"({fact(r.repo, gained[0])}) and {name(gained[1])} ({fact(r.repo, gained[1])}); "
            f"loses most on {name(lost)} ({fact(r.repo, lost)})."
        )
    top = dim_w.sort_values(ascending=False)
    same = (ranking["rank"] == ranking.equal_weight_rank).all()
    share = (f"{top.iloc[0]:.0%} of the score each" if np.isclose(top.iloc[0], top.iloc[1])
             else f"{top.iloc[0]:.0%} and {top.iloc[1]:.0%} of the score")
    notes.append(
        f"Weights: {name(top.index[0])} and {name(top.index[1])} carry {share}; "
        f"{name(top.index[-1])} only {top.iloc[-1]:.0%}. "
        + ("Weighting every metric equally gives the same order."
           if same else "Weighting every metric equally changes the order.")
    )
    return notes


def _plot_profile(ranking, inputs, model, colors, labels, path: Path) -> None:
    """Small-multiples bars: one panel per dimension, repos in rank order, plus ranking notes."""
    order = list(ranking.repo)
    dims = list(model.dimension.unique())
    dim_w = model.drop_duplicates("dimension").set_index("dimension").dim_weight
    sub = ranking.set_index("repo")
    ylabels = [f"#{sub.at[r, 'rank']}  {_short(r)}" for r in order]

    fig = plt.figure(figsize=(18, 9.5))
    gs = fig.add_gridspec(2, 4, width_ratios=[1, 1, 1, 1.35], left=0.075, right=0.985,
                          top=0.80, bottom=0.08, wspace=0.42, hspace=0.62)
    for i, dim in enumerate(dims):
        ax = fig.add_subplot(gs[i // 3, i % 3])
        metrics = model[model.dimension == dim]
        data = pd.DataFrame({"repo": order, "subscore": sub.loc[order, dim].values})
        sns.barplot(data=data, x="subscore", y="repo", hue="repo", palette=colors, order=order,
                    hue_order=order, legend=False, width=0.62, saturation=1, ax=ax)
        for j, r in enumerate(order):
            raw = " · ".join(METRIC_TEXT[m][1].format(inputs.at[r, m]) for m in metrics.metric)
            ax.annotate(f"{data.subscore[j]:.0f}", (data.subscore[j], j), xytext=(5, 0),
                        textcoords="offset points", va="center", fontweight="bold", fontsize=10)
            ax.annotate(raw, (data.subscore[j], j), xytext=(30, 0), textcoords="offset points",
                        va="center", color=MUTED, fontsize=9)
        ax.set_title(f"{dim.replace('_', ' ').capitalize()}  ·  {dim_w[dim]:.0%} of score", pad=24)
        arrows = " · ".join(f"{METRIC_TEXT[m][0]} {'↑' if h == 'higher' else '↓'}"
                            for m, h in zip(metrics.metric, metrics.healthier))
        ax.text(0, 1.04, arrows, transform=ax.transAxes, color=MUTED, fontsize=9)
        ax.set(xlim=(0, 175), xticks=[0, 50, 100], xlabel="subscore (0-100, 100 = best of three)",
               ylabel="")
        ax.set_yticks(range(len(order)), ylabels)
        ax.grid(axis="y", visible=False)
        ax.tick_params(axis="y", length=0)
        for t, r in zip(ax.get_yticklabels(), order):
            t.set(color=colors[r], fontweight="bold")

    # Ranking and the reasons behind it
    ax = fig.add_subplot(gs[:, 3])
    ax.axis("off")
    ax.text(0, 1.0, "Final ranking", fontsize=14, fontweight="bold", va="top")
    y = 0.93
    for r in ranking.itertuples():
        ax.text(0, y, f"#{r.rank}", fontsize=20, fontweight="bold", color=colors[r.repo], va="top")
        ax.text(0.13, y, _short(r.repo), fontsize=20, fontweight="bold", va="top")
        ax.text(1.0, y, f"{r.score:.1f}", fontsize=20, color=colors[r.repo], ha="right", va="top")
        y -= 0.075
    ax.text(0, y + 0.012, "composite score, 0-100", color=MUTED, fontsize=9, va="top")
    y -= 0.05
    ax.text(0, y, "Why this order", fontsize=14, fontweight="bold", va="top")
    y -= 0.05
    for note in _ranking_notes(ranking, inputs, model):
        lines = textwrap.wrap(note, 48)
        ax.text(0, y, "•", fontsize=11, va="top")
        ax.text(0.045, y, "\n".join(lines), fontsize=10.5, va="top", linespacing=1.45)
        y -= 0.034 * len(lines) + 0.025

    _header(fig, "Package health by dimension",
            "Bars = dimension subscore (metrics min-max scaled across the three repos, weighted per "
            "health_model.yml) · gray = raw metric value · ↑/↓ = direction that is healthier · "
            "panels ordered healthiest first")
    fig.savefig(path)
    plt.close(fig)


def _plot_trends(monthly, order, colors, labels, path: Path) -> None:
    """Monthly small multiples: one panel per mart_repo_monthly metric, one line per repo."""
    monthly = monthly.assign(month=pd.to_datetime(monthly.month))
    complete = monthly[~monthly.is_partial_month].copy()
    partial = monthly.loc[monthly.is_partial_month, "month"].min()

    fig, axes = plt.subplots(2, 4, figsize=(18, 9), sharex=True)
    fig.subplots_adjust(left=0.05, right=0.985, top=0.83, bottom=0.07, wspace=0.28, hspace=0.38)
    for ax, (col, (title, ylabel, scale)) in zip(axes.flat, TREND_PANELS.items()):
        data = monthly if scale != "hours" else monthly[monthly[col] > 0]
        sns.scatterplot(data=data, x="month", y=col, hue="repo", palette=colors, hue_order=order,
                        s=14, alpha=0.3, linewidth=0, legend=False, ax=ax)
        complete["smooth"] = complete.groupby("repo")[col].transform(
            lambda s: s.rolling(3, center=True, min_periods=1).mean())
        sns.lineplot(data=complete, x="month", y="smooth", hue="repo", palette=colors,
                     hue_order=order, lw=2.2, legend=False, ax=ax)
        if pd.notna(partial):
            ax.axvspan(partial, partial + pd.offsets.MonthEnd(1), color=GRID, alpha=0.6, lw=0)
        if scale == "hours":
            _hours_axis(ax)
        elif scale == "share":
            ax.yaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0))
            ax.set_ylim(0, 1.02)
        else:
            ax.set_ylim(bottom=0)
        ax.set(title=title, xlabel="", ylabel=ylabel)
        ax.grid(axis="x", visible=False)
        ax.xaxis.set_major_locator(mdates.MonthLocator(bymonth=[1, 7]))
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%b '%y"))

    _ranked_legend(fig, order, labels, colors, marker="", loc="upper right",
                   bbox_to_anchor=(0.985, 0.99), ncol=len(order), fontsize=11)
    span = f"{monthly.month.min():%b %Y} – {monthly.month.max():%b %Y}"
    _header(fig, "Monthly activity, throughput, and responsiveness",
            f"{span} · lines = 3-month rolling mean of complete months, dots = raw monthly values · "
            "shaded = current partial month · legend in rank order (score)")
    fig.savefig(path)
    plt.close(fig)


def _plot_relationship(monthly, order, colors, labels, path: Path) -> None:
    """Bubble chart per repo-month: review speed vs. merge ratio, sized by active authors."""
    data = monthly[~monthly.is_partial_month & (monthly.median_first_review_hours > 0)].dropna(
        subset=["merge_ratio"])
    vmax = data.active_contributors.max()
    smax = 900  # marker area for the busiest month; area is proportional to authors

    fig, ax = plt.subplots(figsize=(13, 8.5))
    fig.subplots_adjust(left=0.08, right=0.97, top=0.84, bottom=0.09)
    sns.scatterplot(data=data, x="median_first_review_hours", y="merge_ratio", hue="repo",
                    hue_order=order, palette=colors, size="active_contributors",
                    sizes=(0, smax), size_norm=(0, vmax), alpha=0.45, edgecolor="white",
                    linewidth=0.8, legend=False, ax=ax)
    # Each repo's typical month: median of its monthly values
    typical = data.groupby("repo")[["median_first_review_hours", "merge_ratio"]].median()
    for r in order:
        x, y = typical.loc[r]
        ax.scatter(x, y, s=170, color=colors[r], edgecolor=INK, linewidth=1.6, zorder=5)
        ax.annotate(labels[r], (x, y), xytext=(10, 8), textcoords="offset points",
                    fontsize=11.5, fontweight="bold", color=colors[r], zorder=6,
                    path_effects=[pe.withStroke(linewidth=3.5, foreground="white")])
    _hours_axis(ax, "x")
    ax.yaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0))
    ax.set(xlabel="median time to first review (log scale)",
           ylabel="merge ratio: merged ÷ (merged + closed unmerged)")
    ax.text(0.01, 0.98, "upper left = healthier: faster review, more PRs merged", transform=ax.transAxes,
            color=MUTED, fontsize=10, va="top")

    repo_legend = _ranked_legend(ax, order, labels, colors, marker="o", loc="lower left",
                                 title="rank (score)", fontsize=10.5, title_fontsize=10)
    ax.add_artist(repo_legend)
    steps = [v for v in (10, 25, 50, 100, 200) if v <= vmax][-3:]
    sizes = [plt.scatter([], [], s=smax * v / vmax, color="#9ca3af", alpha=0.5) for v in steps]
    ax.legend(sizes, [f"{v} authors" for v in steps], loc="lower right", frameon=False,
              title="active PR authors / month", labelspacing=1.6, borderpad=1.2,
              fontsize=10, title_fontsize=10)

    _header(fig, "Review speed vs. merge ratio, by month",
            "One bubble per repo-month (complete months) · area = active PR authors that month · "
            "outlined dot = repo's median month", y=0.965)
    fig.savefig(path)
    plt.close(fig)


@task(name="plot")
def plot(repos: list[str]) -> list[str]:
    """Task 6: write the dimension profile, monthly trends, and relationship PNGs to plots/."""
    with duckdb.connect(str(DB_PATH)) as con:
        ranking = con.execute("SELECT * FROM health_ranking ORDER BY rank").df()
        inputs = con.execute("SELECT * FROM mart_health_inputs").df().set_index("repo")
        monthly = con.execute("SELECT * FROM mart_repo_monthly ORDER BY repo, month").df()
    model = _load_health_model(list(inputs.columns))
    colors = dict(zip(repos, PALETTE))
    order = list(ranking.repo)
    labels = {r.repo: f"#{r.rank} {_short(r.repo)} ({r.score:.1f})" for r in ranking.itertuples()}

    PLOT_DIR.mkdir(exist_ok=True)
    _style()
    paths = [PLOT_DIR / f for f in ("1_dimension_profile.png", "2_monthly_trends.png",
                                    "3_review_vs_merge.png")]
    _plot_profile(ranking, inputs, model, colors, labels, paths[0])
    _plot_trends(monthly, order, colors, labels, paths[1])
    _plot_relationship(monthly, order, colors, labels, paths[2])
    for p in paths:
        get_run_logger().info(f"Wrote {p}")
    return [str(p) for p in paths]


@task(name="publish_plots")
def publish_plots(paths: list[str]) -> list[str]:
    """Task 7: upload the plot PNGs to S3 as public-read objects and return their URLs."""
    s3 = boto3.client("s3")
    urls = []
    for p in map(Path, paths):
        key = S3_PREFIX + p.name
        s3.upload_file(str(p), S3_BUCKET, key,
                       ExtraArgs={"ACL": "public-read", "ContentType": "image/png"})
        urls.append(f"https://{S3_BUCKET}.s3.amazonaws.com/{key}")
        get_run_logger().info(f"Uploaded {p} -> {urls[-1]}")
    return urls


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
                pulls = extract_pulls.map(repos, [since[r]["pulls"] for r in repos], batch)
                reviews = extract_reviews.map(repos, pulls, batch)
                for repo, c, p, r, rel in zip(
                    repos, commits.result(), pulls.result(), reviews.result(), releases.result()
                ):
                    logger.info(f"{repo}: {c} commits, {r} reviews on {p['prs']} PRs, {rel} releases")

            # Task 2: Ingest
            with log_to_file("2_ingest.log"):
                load_raw()

            # Task 3: dbt build (dbt writes its own logs/dbt.log)
            dbt_build()

            # Task 4: Validate
            with log_to_file("4_validate.log"):
                validate(repos)

            # Task 5: Model and rank
            with log_to_file("5_model.log"):
                model_health()

            # Task 6: Plot
            with log_to_file("6_plot.log"):
                paths = plot(repos)

            # Task 7: Publish plots to S3
            with log_to_file("7_publish.log"):
                publish_plots(paths)

            logger.info("Run complete")
        finally:
            # Record even interrupted runs, since their requests still used quota
            stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            with ODOMETER.open("a") as f:
                f.write(f"{stamp}\t{odometer.count}\t{odometer.points}\n")
            logger.info(f"API odometer: {odometer.count} requests, {odometer.points} points this run")


if __name__ == "__main__":
    package_health()
