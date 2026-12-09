import httpx

WIKI_API_URLS = {
    "enwiki": "https://en.wikipedia.org/w/api.php",
    "nlwiki": "https://nl.wikipedia.org/w/api.php",
}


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
        raise TypeError(f"MediaWiki API error: {error_code}")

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
