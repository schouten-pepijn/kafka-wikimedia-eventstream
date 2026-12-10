"""Check watchlist loading, Wikimedia requests, and pageviews snapshot writes."""

import json
from datetime import date, datetime
from io import StringIO
from pathlib import Path

import httpx
import pytest

import pageviews
from pageviews import (
    PageviewRecord,
    fetch_daily_pageviews,
    load_watchlist,
    resolve_article_title,
    save_pageviews_snapshot,
)


def test_fetch_watchlist_pageviews_preserves_subject_and_wiki(
    monkeypatch,
) -> None:
    entries = [
        ("ai", "enwiki", "Artificial intelligence"),
        ("ai", "nlwiki", "Kunstmatige intelligentie"),
    ]
    calls = []

    monkeypatch.setattr(pageviews, "load_watchlist", lambda path: entries)
    monkeypatch.setattr(
        pageviews,
        "resolve_article_title",
        lambda client, wiki, candidate: candidate,
    )

    def fake_fetch(
        client,
        subject_key,
        wiki,
        title,
        start_date,
        end_date,
    ):
        calls.append((subject_key, wiki, title, start_date, end_date))
        return [
            pageviews.PageviewRecord(
                subject_key,
                wiki,
                title,
                start_date,
                100,
            )
        ]

    monkeypatch.setattr(pageviews, "fetch_daily_pageviews", fake_fetch)

    start_date = date(2026, 12, 1)
    end_date = date(2026, 12, 3)

    with httpx.Client() as client:
        records = pageviews.fetch_watchlist_pageviews(
            client,
            start_date,
            end_date,
        )

    assert calls == [
        ("ai", "enwiki", "Artificial intelligence", start_date, end_date),
        ("ai", "nlwiki", "Kunstmatige intelligentie", start_date, end_date),
    ]
    assert [record.subject_key for record in records] == ["ai", "ai"]
    assert [record.wiki for record in records] == ["enwiki", "nlwiki"]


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
            "taylor_swift", "enwiki", "Taylor Swift", date(2026, 12, 2), 0
        ),
        PageviewRecord(
            "taylor_swift", "enwiki", "Taylor Swift", date(2026, 12, 3), 145
        ),
    ]


def test_fetch_daily_pageviews_reports_ambiguous_not_found() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, request=request)

    transport = httpx.MockTransport(respond)
    with (
        httpx.Client(transport=transport) as client,
        pytest.raises(
            pageviews.AmbiguousPageviewsResponseError,
            match="may mean zero views or that data is not available",
        ),
    ):
        fetch_daily_pageviews(
            client,
            "amsterdam",
            "enwiki",
            "Amsterdam",
            date(2026, 12, 1),
            date(2026, 12, 3),
        )


def test_fetch_daily_pageviews_rejects_empty_time_series() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"items": []})

    transport = httpx.MockTransport(respond)
    with (
        httpx.Client(transport=transport) as client,
        pytest.raises(
            pageviews.AmbiguousPageviewsResponseError,
            match="empty response will not be expanded into zero-view records",
        ),
    ):
        fetch_daily_pageviews(
            client,
            "amsterdam",
            "enwiki",
            "Amsterdam",
            date(2026, 12, 1),
            date(2026, 12, 3),
        )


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


def test_resolve_article_title_reports_api_error() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"error": {"code": "maxlag"}})

    transport = httpx.MockTransport(respond)
    with (
        httpx.Client(transport=transport) as client,
        pytest.raises(RuntimeError, match="MediaWiki API error: maxlag"),
    ):
        resolve_article_title(client, "enwiki", "Amsterdam")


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


def test_load_watchlist_expands_subjects_by_wiki(monkeypatch) -> None:
    path = Path("watchlist.json")
    payload = json.dumps(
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
    )

    def fake_read_text(self: Path, encoding: str | None = None) -> str:
        assert self == path
        assert encoding == "utf-8"
        return payload

    monkeypatch.setattr(Path, "read_text", fake_read_text)

    assert load_watchlist(path) == [
        ("netherlands", "enwiki", "Netherlands"),
        ("netherlands", "nlwiki", "Nederland"),
    ]


def test_save_pageviews_snapshot_records_metadata_and_replaces_snapshot(
    monkeypatch,
) -> None:
    target_path = Path("data/pageviews/watchlist_snapshot.json")
    temporary_path = target_path.with_suffix(".tmp")
    written_text: list[str] = []
    replaced_paths: list[tuple[Path, Path]] = []

    class MemoryFile(StringIO):
        def __exit__(self, *args) -> None:
            written_text.append(self.getvalue())
            super().__exit__(*args)

        def fileno(self) -> int:
            return 1

    def fake_open(
        path: Path,
        mode: str = "r",
        buffering: int = -1,
        encoding: str | None = None,
        errors: str | None = None,
        newline: str | None = None,
    ) -> MemoryFile:
        assert path == temporary_path
        assert mode == "w"
        assert encoding == "utf-8"
        return MemoryFile()

    def fake_replace(source: str | Path, destination: str | Path) -> None:
        replaced_paths.append((Path(source), Path(destination)))

    monkeypatch.setattr(Path, "mkdir", lambda self, parents, exist_ok: None)
    monkeypatch.setattr(Path, "open", fake_open)
    monkeypatch.setattr(pageviews.os, "fsync", lambda file_descriptor: None)
    monkeypatch.setattr(pageviews.os, "replace", fake_replace)

    first_record = PageviewRecord(
        "amsterdam", "enwiki", "Amsterdam", date(2026, 12, 1), 120
    )
    save_pageviews_snapshot(
        [first_record], date(2026, 12, 1), date(2026, 12, 30), target_path
    )

    first_snapshot = json.loads(written_text[0])
    assert first_snapshot["source"] == "wikimedia_pageviews"
    assert datetime.fromisoformat(first_snapshot["fetched_at"]).tzinfo is not None
    assert first_snapshot["start_date"] == "2026-12-01"
    assert first_snapshot["end_date"] == "2026-12-30"
    assert first_snapshot["records"] == [
        {
            "subject_key": "amsterdam",
            "wiki": "enwiki",
            "title": "Amsterdam",
            "pageview_date": "2026-12-01",
            "views": 120,
        }
    ]

    second_record = PageviewRecord(
        "amsterdam", "nlwiki", "Amsterdam", date(2026, 12, 2), 95
    )
    save_pageviews_snapshot(
        [second_record], date(2026, 12, 2), date(2026, 12, 31), target_path
    )

    second_snapshot = json.loads(written_text[1])
    assert second_snapshot["records"] == [
        {
            "subject_key": "amsterdam",
            "wiki": "nlwiki",
            "title": "Amsterdam",
            "pageview_date": "2026-12-02",
            "views": 95,
        }
    ]
    assert replaced_paths == [
        (temporary_path, target_path),
        (temporary_path, target_path),
    ]
