"""Fetch daily Wikimedia pageviews for the configured article watchlist.

This batch job resolves canonical article titles, fetches a bounded date range,
and atomically saves a local snapshot for the dashboard. It does not publish to
Kafka or modify the streaming Bronze, Silver, or Gold tables.
"""

import json
import logging
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import quote

import httpx
from pageviews_snapshot import PageviewRecord

LOGGER = logging.getLogger(__name__)
WIKI_PROJECTS = {
    "enwiki": "en.wikipedia.org",
    "nlwiki": "nl.wikipedia.org",
}
WATCHLIST_PATH = Path(__file__).with_name("pageviews_watchlist.json")
PAGEVIEWS_SNAPSHOT_PATH = (
    Path(__file__).with_name("data") / "pageviews" / "watchlist_snapshot.json"
)
PAGEVIEWS_LOOKBACK_DAYS = 30
PAGEVIEWS_LATEST_DAY_DELAY = 3
WIKI_API_URLS = {
    "enwiki": "https://en.wikipedia.org/w/api.php",
    "nlwiki": "https://nl.wikipedia.org/w/api.php",
}


class AmbiguousPageviewsResponseError(RuntimeError):
    """AQS did not return data that can safely be interpreted as zero views."""


def save_pageviews_snapshot(
    records: list[PageviewRecord],
    start_date: date,
    end_date: date,
    path: Path = PAGEVIEWS_SNAPSHOT_PATH,
) -> None:
    """Atomically replace the local pageviews snapshot with this fetched range."""
    snapshot: dict[str, object] = {
        "source": "wikimedia_pageviews",
        "fetched_at": datetime.now(UTC).isoformat(),
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "records": [
            {
                "subject_key": record.subject_key,
                "wiki": record.wiki,
                "title": record.title,
                "pageview_date": record.pageview_date.isoformat(),
                "views": record.views,
            }
            for record in records
        ],
    }

    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = path.with_suffix(".tmp")

    with temporary_path.open("w", encoding="utf-8") as file:
        json.dump(snapshot, file, indent=2)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())

    os.replace(temporary_path, path)


def fetch_watchlist_pageviews(
    client: httpx.Client,
    start_date: date,
    end_date: date,
    watchlist_path: Path = WATCHLIST_PATH,
) -> list[PageviewRecord]:
    """Fetch daily pageviews for every page in the watchlist, sequentially."""
    if start_date > end_date:
        raise ValueError("start_date must be on or before end_date")

    records: list[PageviewRecord] = []

    for subject_key, wiki, candidate in load_watchlist(watchlist_path):
        canonical_title = resolve_article_title(client, wiki, candidate)
        records.extend(
            fetch_daily_pageviews(
                client,
                subject_key,
                wiki,
                canonical_title,
                start_date,
                end_date,
            )
        )

    return records


def fetch_daily_pageviews(
    client: httpx.Client,
    subject_key: str,
    wiki: str,
    canonical_title: str,
    start_date: date,
    end_date: date,
) -> list[PageviewRecord]:
    """Fetch daily counts over an inclusive range, filling omitted dates with zero.

    AQS omits zero-view days from successful time-series responses. A 404 or
    empty time series is ambiguous, so it raises
    :class:`AmbiguousPageviewsResponseError` instead of being treated as zero.
    """
    project = WIKI_PROJECTS.get(wiki)
    if project is None:
        raise ValueError(f"Unsupported wiki: {wiki}")

    if not subject_key.strip():
        raise ValueError("subject_key must not be empty")

    if not canonical_title.strip():
        raise ValueError("Canonical title must not be empty")

    if start_date > end_date:
        raise ValueError("start_date must be on or before end_date")

    # The API uses underscores between title words and expects a URL-safe path.
    article = quote(canonical_title.replace(" ", "_"), safe="")
    url = (
        "https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/"
        f"{project}/all-access/all-agents/{article}/daily/"
        f"{start_date:%Y%m%d}/{end_date:%Y%m%d}"
    )

    response = client.get(url)
    try:
        response.raise_for_status()

    except httpx.HTTPStatusError as exc:
        if response.status_code == 404:
            raise AmbiguousPageviewsResponseError(
                "AQS returned 404 for "
                f"{wiki}:{canonical_title} from {start_date} through {end_date}. "
                "The response may mean zero views or that data is not available; "
                "it will not be recorded as zero."
            ) from exc
        raise

    payload: object = response.json()
    if not isinstance(payload, dict):
        raise TypeError("Pageviews API returned a non-object JSON response")

    items = payload.get("items")
    if not isinstance(items, list):
        raise TypeError("Pageviews API response has no items list")

    if not items:
        raise AmbiguousPageviewsResponseError(
            "AQS returned no daily records for "
            f"{wiki}:{canonical_title} from {start_date} through {end_date}; "
            "an empty response will not be expanded into zero-view records."
        )

    views_by_date: dict[date, int] = {}
    seen_dates: set[date] = set()

    for item in items:
        if not isinstance(item, dict):
            raise TypeError("Pageviews API returned an invalid item")

        timestamp = item.get("timestamp")
        views = item.get("views")
        if not isinstance(timestamp, str):
            raise TypeError("Pageviews item has no timestamp string")

        if not isinstance(views, int) or isinstance(views, bool) or views < 0:
            raise TypeError("Pageviews item has an invalid views count")

        try:
            # AQS returns one UTC-midnight timestamp for each daily count.
            timestamp_value = datetime.strptime(timestamp, "%Y%m%d%H").replace(
                tzinfo=UTC
            )

        except ValueError as exc:
            raise ValueError(f"Invalid pageviews timestamp: {timestamp}") from exc

        if timestamp_value.hour != 0:
            raise ValueError(f"Expected a daily UTC timestamp, got {timestamp}")

        pageview_date = timestamp_value.date()
        if not start_date <= pageview_date <= end_date:
            raise ValueError(f"Pageviews date outside requested range: {timestamp}")

        if pageview_date in seen_dates:
            raise ValueError(f"Duplicate pageviews date: {pageview_date}")

        seen_dates.add(pageview_date)
        views_by_date[pageview_date] = views

    # AQS omits zero-view days from successful time-series responses.
    records: list[PageviewRecord] = []
    pageview_date = start_date
    while pageview_date <= end_date:
        records.append(
            PageviewRecord(
                subject_key,
                wiki,
                canonical_title,
                pageview_date,
                views_by_date.get(pageview_date, 0),
            )
        )
        pageview_date += timedelta(days=1)

    return records


def resolve_article_title(
    client: httpx.Client,
    wiki: str,
    candidate: str,
) -> str:
    """Return a page's canonical title, following redirects.

    Raises:
        ValueError: If the wiki or candidate title is invalid.
        RuntimeError: If the API response is unexpected or the page is missing.
        httpx.HTTPStatusError: If the API returns an unsuccessful HTTP status.
    """
    api_url = WIKI_API_URLS.get(wiki)
    if api_url is None:
        raise ValueError(f"Unsupported wiki: {wiki}")

    if not candidate.strip():
        raise ValueError("Candidate title must not be empty")

    response = client.get(
        api_url,
        params={
            "action": "query",
            "format": "json",
            "formatversion": 2,
            "redirects": 1,
            "maxlag": 5,
            "titles": candidate.strip(),
        },
    )
    response.raise_for_status()

    payload: object = response.json()
    if not isinstance(payload, dict):
        raise TypeError("MediaWiki returned a non-object JSON response")

    api_error = payload.get("error")
    if isinstance(api_error, dict):
        error_code = api_error.get("code", "unknown")
        raise RuntimeError(f"MediaWiki API error: {error_code}")

    query = payload.get("query")
    if not isinstance(query, dict):
        raise TypeError("MediaWiki response has no query object")

    pages = query.get("pages")
    if not isinstance(pages, list) or len(pages) != 1:
        raise RuntimeError("Expected one page in the MediaWiki response")

    page = pages[0]
    if not isinstance(page, dict):
        raise TypeError("MediaWiki returned an invalid page record")

    if "missing" in page or "invalid" in page:
        raise RuntimeError(f"Page does not exist or has an invalid title: {candidate}")

    if page.get("ns") != 0:
        raise RuntimeError(f"Candidate is not an article page: {candidate}")

    canonical_title = page.get("title")
    if not isinstance(canonical_title, str) or not canonical_title:
        raise RuntimeError("MediaWiki response has no canonical title")

    return canonical_title


def load_watchlist(path: Path) -> list[tuple[str, str, str]]:
    """Load subjects as (subject key, wiki, candidate title) rows."""
    payload: object = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise TypeError("Watchlist must contain a JSON object")

    subjects = payload.get("subjects")
    if not isinstance(subjects, list):
        raise TypeError("Watchlist field 'subjects' must be a list")

    entries: list[tuple[str, str, str]] = []
    seen_subjects: set[str] = set()

    for subject in subjects:
        if not isinstance(subject, dict):
            raise TypeError("Each watchlist subject must be a JSON object")

        subject_key = subject.get("subject_key")
        pages = subject.get("pages")
        if not isinstance(subject_key, str) or not subject_key.strip():
            raise ValueError("Each subject needs a non-empty subject_key")

        if subject_key in seen_subjects:
            raise ValueError(f"Duplicate subject_key: {subject_key}")

        if not isinstance(pages, dict):
            raise TypeError(f"Subject {subject_key} needs a pages object")

        if set(pages) != set(WIKI_API_URLS):
            raise ValueError(
                f"Subject {subject_key} must define exactly these wikis: "
                f"{sorted(WIKI_API_URLS)}"
            )

        seen_subjects.add(subject_key)
        for wiki in WIKI_API_URLS:
            title = pages.get(wiki)
            if not isinstance(title, str) or not title.strip():
                raise ValueError(f"Subject {subject_key} has no title for {wiki}")

            entries.append((subject_key, wiki, title.strip()))

    return entries


def main() -> None:
    """Fetch and save recent daily pageviews for every watchlist article.

    The latest date is held back by a few days because recent daily counts may
    still be incomplete. The saved snapshot is read by the dashboard; this
    batch job remains separate from the live Kafka and Spark pipeline.
    """
    user_agent = os.environ.get("WIKI_USER_AGENT", "").strip()
    if not user_agent:
        raise SystemExit("Set WIKI_USER_AGENT to a lab name and your contact.")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    end_date = datetime.now(UTC).date() - timedelta(days=PAGEVIEWS_LATEST_DAY_DELAY)
    start_date = end_date - timedelta(days=PAGEVIEWS_LOOKBACK_DAYS - 1)
    timeout = httpx.Timeout(15.0, connect=5.0)

    with httpx.Client(
        headers={"User-Agent": user_agent},
        timeout=timeout,
    ) as client:
        LOGGER.info(
            "Fetching watchlist pageviews from %s through %s",
            start_date,
            end_date,
        )
        records = fetch_watchlist_pageviews(client, start_date, end_date)

        save_pageviews_snapshot(records, start_date, end_date)
        LOGGER.info("Saved pageviews snapshot to %s", PAGEVIEWS_SNAPSHOT_PATH)

    LOGGER.info(
        "Fetched %s daily pageview records",
        len(records),
    )


if __name__ == "__main__":
    main()
