"""Check retry rules and handling of selected Wikimedia events."""

from unittest.mock import Mock

import httpx
import pytest
from httpx_sse import SSEError, ServerSentEvent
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
    """Build a Tenacity retry state containing the previous attempt's error."""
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
    # A fixed base delay keeps this test predictable and avoids sleeping.
    monkeypatch.setattr(producer, "BACKOFF", lambda retry_state: 3.0)
    error = make_http_error(503, retry_after)

    actual = producer.wait_before_retry(make_retry_state(error))

    assert actual == expected


def test_selected_edit_is_published_and_handled(monkeypatch: pytest.MonkeyPatch) -> None:
    publish_mock = Mock()
    monkeypatch.setattr(producer, "publish", publish_mock)
    kafka_producer = Mock()
    payload = '{"wiki":"enwiki","type":"edit","title":"Kafka"}'
    event = ServerSentEvent(event="message", data=payload, id="event-1")

    handled = producer.handle_sse(event, kafka_producer)

    assert handled is True
    publish_mock.assert_called_once_with(kafka_producer, "enwiki:Kafka", payload)
