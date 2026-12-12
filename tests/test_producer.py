"""Check producer retry, filtering, and cursor behavior without live services.

HTTP responses, SSE events, and Kafka publishing are represented by small test
objects or mocks, so these checks do not contact Wikimedia or Kafka.
"""

import json
from unittest.mock import MagicMock, Mock

import httpx
import pytest
from httpx_sse import ServerSentEvent, SSEError
from tenacity import RetryCallState, Retrying

import producer


def make_http_error(
    status: int,
    retry_after: str | None = None,
) -> httpx.HTTPStatusError:
    """Build an HTTP status error without sending a network request."""
    headers = {}
    if retry_after is not None:
        headers["Retry-After"] = retry_after

    request = httpx.Request("GET", "https://example.test/events")
    response = httpx.Response(status, headers=headers, request=request)
    return httpx.HTTPStatusError(
        "Simulated HTTP failure",
        request=request,
        response=response,
    )


def make_retry_state(error: BaseException) -> RetryCallState:
    """Build Tenacity's state object as if one retry attempt had failed.

    Passing the real state type lets the retry-wait function be tested without
    running Tenacity's retry loop or waiting for the selected delay.
    """
    retryer = Retrying()
    state = RetryCallState(
        retry_object=retryer,
        fn=None,
        args=(),
        kwargs={},
    )
    state.set_exception((type(error), error, None))
    return state


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        (400, False),
        (401, False),
        (403, False),
        (404, False),
        (408, True),
        (429, True),
        (500, True),
        (503, True),
    ],
)
def test_http_status_retry_policy(status: int, expected: bool) -> None:
    """Retry temporary HTTP errors but stop on permanent client errors."""
    assert producer.is_retryable(make_http_error(status)) is expected


@pytest.mark.parametrize(
    "error",
    [
        httpx.ConnectError("Connection unavailable"),
        httpx.ReadTimeout("No stream data received"),
        SSEError("Stream interrupted"),
    ],
)
def test_stream_interruptions_are_retryable(error: BaseException) -> None:
    """Reconnect after a network interruption or an SSE stream error."""
    assert producer.is_retryable(error)


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("Kafka delivery failed"),
        OSError("Cannot save the cursor"),
        ValueError("Invalid configuration"),
        KeyboardInterrupt(),
        SystemExit(),
    ],
)
def test_application_failures_and_shutdown_are_not_retryable(
    error: BaseException,
) -> None:
    """Do not retry application failures or explicit process shutdowns."""
    assert not producer.is_retryable(error)


@pytest.mark.parametrize(
    ("retry_after", "expected"),
    [
        (None, 3.0),
        ("not-a-number", 3.0),
        ("2", 3.0),
        ("10", 10.0),
        ("90", 90.0),
    ],
)
def test_retry_after_is_a_minimum_wait(
    monkeypatch: pytest.MonkeyPatch,
    retry_after: str | None,
    expected: float,
) -> None:
    """Treat numeric Retry-After as a minimum, without sleeping in the test."""
    # A fixed base delay keeps this test predictable and avoids sleeping.
    monkeypatch.setattr(producer, "BACKOFF", lambda retry_state: 3.0)
    error = make_http_error(503, retry_after)

    actual = producer.wait_before_retry(make_retry_state(error))

    assert actual == expected


def test_selected_edit_is_published_and_handled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Publish an allowed edit using its wiki and title as the Kafka key."""
    publish_mock = Mock()
    monkeypatch.setattr(producer, "publish", publish_mock)
    kafka_producer = Mock()
    payload = '{"wiki":"enwiki","type":"edit","title":"Kafka"}'
    event = ServerSentEvent(event="message", data=payload, id="event-1")

    handled = producer.handle_sse(event, kafka_producer)

    assert handled is True
    publish_mock.assert_called_once_with(
        kafka_producer,
        producer.TOPIC,
        "enwiki:Kafka",
        payload,
    )


@pytest.mark.parametrize(
    "payload",
    [
        '{"wiki":"dewiki","type":"edit","title":"Other wiki"}',
        "not-json",
        '{"wiki":"enwiki","type":"edit","title":null}',
    ],
    ids=["excluded-wiki", "malformed-json", "invalid-title"],
)
def test_skipped_events_are_handled_without_publishing(
    monkeypatch: pytest.MonkeyPatch,
    payload: str,
) -> None:
    """Skip malformed or out-of-scope events while allowing the cursor onward."""
    publish_mock = Mock()
    monkeypatch.setattr(producer, "publish", publish_mock)
    event = ServerSentEvent(event="message", data=payload, id="event-2")

    handled = producer.handle_sse(event, Mock())

    assert handled is True
    publish_mock.assert_not_called()


def test_closed_stream_reconnects_with_last_handled_cursor(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    """Save a handled SSE ID and send it back when the producer reconnects."""
    event = ServerSentEvent(
        event="message",
        data='{"wiki":"dewiki","type":"edit","title":"Other wiki"}',
        id="resume-123",
    )
    source = Mock()
    source.iter_sse.return_value = [event]

    stream_context = MagicMock()
    stream_context.__enter__.return_value = source

    http_client = Mock()
    client_context = MagicMock()
    client_context.__enter__.return_value = http_client

    monkeypatch.setattr(producer, "MODE", "live")
    monkeypatch.setattr(producer, "ROOT", tmp_path)
    monkeypatch.setenv("WIKI_USER_AGENT", "WikipediaKafkaLab/test")
    monkeypatch.setattr(producer.httpx, "Client", lambda **kwargs: client_context)
    monkeypatch.setattr(producer, "kafka_producer", Mock(return_value=Mock()))
    monkeypatch.setattr(producer, "BACKOFF", lambda retry_state: 0.0)

    headers_seen: list[dict[str, str]] = []

    def fake_connect_sse(client, method, url, *, headers):
        headers_seen.append(dict(headers))
        if len(headers_seen) == 1:
            return stream_context

        # Stop the otherwise endless retry loop after checking the resumed request.
        raise ValueError("Test finished after the reconnect")

    monkeypatch.setattr(producer, "connect_sse", fake_connect_sse)

    with pytest.raises(ValueError, match="Test finished"):
        producer.main()

    assert headers_seen[1]["Last-Event-ID"] == "resume-123"
    cursor_file = tmp_path / "source_cursor.json"
    assert json.loads(cursor_file.read_text(encoding="utf-8")) == {
        "last_event_id": "resume-123"
    }


@pytest.mark.parametrize(
    ("log_type", "log_action"),
    [
        ("move", "move"),
        ("protect", "protect"),
        ("delete", "delete"),
        ("delete", "restore"),
    ],
)
def test_selected_lifecycle_log_is_published_to_lifecycle_topic(
    monkeypatch: pytest.MonkeyPatch,
    log_type: str,
    log_action: str,
) -> None:
    """Send selected move, protection, deletion, and restore logs separately."""
    publish_mock = Mock()
    monkeypatch.setattr(producer, "publish", publish_mock)
    kafka_producer = Mock()

    payload = json.dumps(
        {
            "wiki": "enwiki",
            "type": "log",
            "title": "Gridley, Kansas",
            "log_id": 12345,
            "log_type": log_type,
            "log_action": log_action,
            "log_params": {"example": "preserved"},
        }
    )
    event = ServerSentEvent(event="message", data=payload, id="rc-12345")

    handled = producer.handle_sse(event, kafka_producer)

    assert handled is True
    publish_mock.assert_called_once_with(
        kafka_producer,
        producer.LIFECYCLE_TOPIC,
        "enwiki:log:12345",
        payload,
    )


def test_unselected_lifecycle_log_is_not_published(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ignore unrelated log categories without sending them to Kafka."""
    publish_mock = Mock()
    monkeypatch.setattr(producer, "publish", publish_mock)
    payload = json.dumps(
        {
            "wiki": "enwiki",
            "type": "log",
            "title": "User:Example",
            "log_id": 12346,
            "log_type": "block",
            "log_action": "block",
        }
    )
    event = ServerSentEvent(event="message", data=payload, id="rc-12346")

    handled = producer.handle_sse(event, Mock())

    assert handled is True
    publish_mock.assert_not_called()
