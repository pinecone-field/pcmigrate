"""Which failures are worth waiting for, and one loop that waits (ADR-006).

Classification is by duck type and class name so that ``core`` imports neither the
Pinecone SDK nor opensearch-py. Stdlib only: the Glue job imports this package.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Sequence
from typing import TypeVar

T = TypeVar("T")

TRANSIENT_STATUS = frozenset({408, 429, 500, 502, 503, 504})
TRANSIENT_AWS_CODES = frozenset(
    {
        "InternalError",
        "InternalFailure",
        "InternalServerError",
        "ProvisionedThroughputExceededException",
        "RequestLimitExceeded",
        "RequestTimeout",
        "RequestTimeoutException",
        "ServiceUnavailable",
        "SlowDown",
        "Throttling",
        "ThrottlingException",
        "TooManyRequestsException",
    }
)
TRANSIENT_TYPE_NAMES = frozenset(
    {
        "ConnectionError",
        "PineconeConnectionError",
        "PineconeTimeoutError",
        "EndpointConnectionError",
        "ConnectionClosedError",
        "ConnectTimeoutError",
        "ReadTimeoutError",
        "ResponseStreamingError",
        "IncompleteReadError",
        "ProtocolError",
        "ConnectionTimeout",
        "ConnectError",
        "ConnectTimeout",
        "ReadTimeout",
        "ReadError",
        "WriteError",
        "PoolTimeout",
        "RemoteProtocolError",
    }
)
STAGE_RETRY_DELAYS_S = (30.0, 120.0, 300.0)
REQUEST_RETRY_DELAYS_S = (2.0, 10.0, 30.0)
_CHAIN_DEPTH = 8


def _chain(err: BaseException) -> Iterator[BaseException]:
    seen = 0
    current: BaseException | None = err
    while current is not None and seen < _CHAIN_DEPTH:
        yield current
        current = current.__cause__ or current.__context__
        seen += 1


def _aws_code(err: BaseException) -> str | None:
    response = getattr(err, "response", None)
    if not isinstance(response, dict):
        return None
    code = response.get("Error", {}).get("Code")
    return str(code) if code is not None else None


def _aws_status(err: BaseException) -> int | None:
    response = getattr(err, "response", None)
    if not isinstance(response, dict):
        return None
    status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return status if isinstance(status, int) else None


def _one_is_transient(err: BaseException) -> bool:
    if isinstance(err, ConnectionError):
        return True
    if any(cls.__name__ in TRANSIENT_TYPE_NAMES for cls in type(err).__mro__):
        return True
    status = getattr(err, "status_code", None)
    if isinstance(status, int) and status in TRANSIENT_STATUS:
        return True
    if _aws_code(err) in TRANSIENT_AWS_CODES:
        return True
    aws_status = _aws_status(err)
    return aws_status is not None and aws_status in TRANSIENT_STATUS


def is_transient(err: BaseException) -> bool:
    """True when *err*, or what caused it, is a failure the far side clears by itself.

    Connection drops, request timeouts, throttling, and 5xx answers. A bare
    ``TimeoutError`` is not one: the stages raise it when their own wait runs out.
    """
    return any(_one_is_transient(link) for link in _chain(err))


def call_with_retry(  # noqa: UP047  (PEP 695 syntax would not import on the Glue 3.11 runtime)
    call: Callable[[], T],
    *,
    delays: Sequence[float] = REQUEST_RETRY_DELAYS_S,
    retryable: Callable[[BaseException], bool] = is_transient,
    sleep: Callable[[float], None] = time.sleep,
    on_retry: Callable[[BaseException, int, float], None] | None = None,
) -> T:
    """Run *call*, waiting ``delays[n]`` seconds after the n-th retryable failure."""
    for attempt, delay in enumerate(delays, start=1):
        try:
            return call()
        except Exception as err:
            if not retryable(err):
                raise
            if on_retry is not None:
                on_retry(err, attempt, delay)
            sleep(delay)
    return call()
