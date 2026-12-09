import httpx
import pytest

from pageviews import resolve_article_title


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
