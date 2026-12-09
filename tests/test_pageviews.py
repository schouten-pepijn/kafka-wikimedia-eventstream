import json
from datetime import date

import httpx
import pytest

from pageviews import (
    PageviewRecord,
    fetch_daily_pageviews,
    load_watchlist,
    resolve_article_title,
)


def test_fetch_daily_pageviews_parses_items_and_encodes_title() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "wikimedia.org"
        assert "/Taylor_Swift/daily/20261201/20261203" in request.url.path
        return httpx.Response(
            200,
            json={
                "items": [
                    {"timestamp": "2026120100", "views": 120},
                    {"timestamp": "2026120300", "views": 145},
                ]
            },
        )

    transport = httpx.MockTransport(respond)
    with httpx.Client(transport=transport) as client:
        records = fetch_daily_pageviews(
            client,
            "taylor_swift",
            "enwiki",
            "Taylor Swift",
            date(2026, 12, 1),
            date(2026, 12, 3),
        )

    assert records == [
        PageviewRecord(
            "taylor_swift", "enwiki", "Taylor Swift", date(2026, 12, 1), 120
        ),
        PageviewRecord(
            "taylor_swift", "enwiki", "Taylor Swift", date(2026, 12, 3), 145
        ),
    ]


def test_resolve_article_title_follows_redirect() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "nl.wikipedia.org"
        assert request.url.params["redirects"] == "1"
        return httpx.Response(
            200,
            json={
                "query": {
                    "redirects": [{"from": "Netherlands", "to": "Nederland"}],
                    "pages": [{"pageid": 1146, "ns": 0, "title": "Nederland"}],
                }
            },
        )

    transport = httpx.MockTransport(respond)
    with httpx.Client(transport=transport) as client:
        assert resolve_article_title(client, "nlwiki", "Netherlands") == "Nederland"


def test_resolve_article_title_rejects_missing_page() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "query": {
                    "pages": [{"ns": 0, "title": "No such page", "missing": True}]
                }
            },
        )

    transport = httpx.MockTransport(respond)
    with (
        httpx.Client(transport=transport) as client,
        pytest.raises(RuntimeError, match="does not exist"),
    ):
        resolve_article_title(client, "enwiki", "No such page")


def test_load_watchlist_expands_subjects_by_wiki(tmp_path) -> None:
    path = tmp_path / "watchlist.json"
    path.write_text(
        json.dumps(
            {
                "subjects": [
                    {
                        "subject_key": "netherlands",
                        "pages": {
                            "enwiki": "Netherlands",
                            "nlwiki": "Nederland",
                        },
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    assert load_watchlist(path) == [
        ("netherlands", "enwiki", "Netherlands"),
        ("netherlands", "nlwiki", "Nederland"),
    ]
