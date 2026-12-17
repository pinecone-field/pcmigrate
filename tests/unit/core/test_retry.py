"""Transient-failure classification, the retry loop, and stage-level retry (ADR-006)."""

from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any

import pinecone
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from mypy_boto3_s3 import S3Client
from opensearchpy.exceptions import ConnectionTimeout, NotFoundError, TransportError

from pcmigrate.core.retry import call_with_retry, is_transient
from pcmigrate.core.s3 import make_aws_client, make_client
from pcmigrate.core.stages import Pipeline, PipelineError, RunContext
from pcmigrate.core.state import S3Lock, Stage
from pcmigrate.sources.opensearch.client import ConnectionOptions, OpenSearchClient
from pcmigrate.sources.synthetic import SyntheticSource
from pcmigrate.targets.importer import ImportTimeoutError
from pcmigrate.targets.pinecone_client import SDK_RETRIES
from tests.unit.conftest import BUCKET, REGION
from tests.unit.core.test_stages_pipeline import make_ctx
from tests.unit.fakes import FakeGateway


def _aws(code: str, status: int = 400) -> ClientError:
    return ClientError(
        {"Error": {"Code": code, "Message": "x"}, "ResponseMetadata": {"HTTPStatusCode": status}},
        "GetObject",
    )


@pytest.mark.parametrize(
    "err",
    [
        ConnectionResetError("peer"),
        pinecone.RateLimitError("slow", 429),
        pinecone.ServiceError("down", 503),
        pinecone.PineconeConnectionError("dns"),
        pinecone.PineconeTimeoutError("timed out"),
        _aws("ThrottlingException"),
        _aws("SlowDown", 503),
        _aws("Whatever", 500),
        EndpointConnectionError(endpoint_url="https://s3"),
        ConnectionTimeout("TIMEOUT", "read timed out", None),
        TransportError(503, "unavailable"),
    ],
)
def test_transient_failures_are_recognized(err: Exception) -> None:
    assert is_transient(err)
    wrapped = RuntimeError("stage failed")
    wrapped.__cause__ = err
    assert is_transient(wrapped)


@pytest.mark.parametrize(
    "err",
    [
        ValueError("bad mapping"),
        TimeoutError("OSIS scan did not settle"),
        ImportTimeoutError("import still running"),
        pinecone.ApiError("Failed to deserialize the JSON body", 422),
        pinecone.NotFoundError("no index", 404),
        _aws("AccessDenied", 403),
        _aws("NoSuchKey", 404),
        NotFoundError(404, "index_not_found_exception"),
    ],
)
def test_permanent_failures_are_not_retried(err: Exception) -> None:
    assert not is_transient(err)


def test_call_with_retry_waits_then_returns_or_gives_up() -> None:
    waits: list[float] = []
    heard: list[tuple[int, float]] = []
    outcomes: list[Any] = [ConnectionResetError("a"), _aws("Throttling"), "done"]

    def call() -> str:
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return str(outcome)

    result = call_with_retry(
        call,
        delays=(1.0, 2.0, 3.0),
        sleep=waits.append,
        on_retry=lambda err, attempt, delay: heard.append((attempt, delay)),
    )
    assert result == "done" and waits == [1.0, 2.0] and heard == [(1, 1.0), (2, 2.0)]

    waits.clear()
    with pytest.raises(ConnectionResetError):
        call_with_retry(
            lambda: (_ for _ in ()).throw(ConnectionResetError("x")),
            delays=(1.0, 2.0),
            sleep=waits.append,
        )
    assert waits == [1.0, 2.0]

    waits.clear()
    with pytest.raises(ValueError, match="bad"):
        call_with_retry(lambda: (_ for _ in ()).throw(ValueError("bad")), sleep=waits.append)
    assert not waits


def test_clients_carry_the_retry_configuration() -> None:
    for client in (make_aws_client("sqs", REGION), make_client(REGION), make_client(REGION)):
        assert client.meta.config.retries["mode"] == "standard"
        assert client.meta.config.retries["total_max_attempts"] == 11
    assert SDK_RETRIES.max_retries == 6 and 429 in SDK_RETRIES.retryable_status_codes


class _FlakyTransport:
    def __init__(self, failures: list[Exception]) -> None:
        self.failures = failures
        self.calls = 0

    def perform_request(self, method: str, path: str, params: Any = None, body: Any = None) -> Any:
        self.calls += 1
        if self.failures:
            raise self.failures.pop(0)
        return {"ok": True}


def test_opensearch_client_retries_outages_but_not_backpressure() -> None:
    waits: list[float] = []
    transport = _FlakyTransport(
        [ConnectionTimeout("TIMEOUT", "read timed out", None), TransportError(503, "x")]
    )
    client = OpenSearchClient(
        ConnectionOptions(url="http://localhost:9200"), transport=transport, sleep=waits.append
    )
    assert client.get("/_cluster/health") == {"ok": True}
    assert transport.calls == 3 and waits == [2.0, 10.0]

    waits.clear()
    transport = _FlakyTransport([TransportError(429, "circuit_breaking_exception")])
    client = OpenSearchClient(
        ConnectionOptions(url="http://localhost:9200"), transport=transport, sleep=waits.append
    )
    with pytest.raises(TransportError):
        client.get("/_search")
    assert transport.calls == 1 and not waits

    transport = _FlakyTransport([NotFoundError(404, "index_not_found_exception")])
    client = OpenSearchClient(
        ConnectionOptions(url="http://localhost:9200"), transport=transport, sleep=waits.append
    )
    with pytest.raises(NotFoundError):
        client.get("/missing")
    assert transport.calls == 1


class _FlakyStage:
    name = Stage.PREPARE_INDEX

    def __init__(self, failures: list[Exception]) -> None:
        self.failures = failures
        self.runs = 0

    def is_complete(self, manifest: Any) -> bool:
        return bool(manifest.is_complete(self.name))

    def run(self, ctx: Any) -> dict[str, Any]:
        self.runs += 1
        if self.failures:
            raise self.failures.pop(0)
        return {"index": "x"}


def _pipeline_ctx(s3: S3Client, tmp_path: Path) -> tuple[RunContext, io.StringIO, S3Lock]:
    source = SyntheticSource(rows=10, dimension=4, partitions=1)
    ctx, out = make_ctx(s3, source, FakeGateway(import_records=10), tmp_path)
    return ctx, out, S3Lock(s3, BUCKET, "syn")


def test_pipeline_retries_a_stage_that_failed_on_a_transient_error(
    s3: S3Client, tmp_path: Path
) -> None:
    ctx, out, lock = _pipeline_ctx(s3, tmp_path)
    waits: list[float] = []
    stage = _FlakyStage([pinecone.ServiceError("down", 503), ConnectionResetError("peer")])
    Pipeline([stage], retry_delays=(5.0, 7.0, 9.0), sleep=waits.append).run(
        ctx, lock, until=Stage.PREPARE_INDEX
    )
    assert stage.runs == 3 and waits == [5.0, 7.0]
    record = ctx.manifest.stage(Stage.PREPARE_INDEX)
    assert ctx.manifest.is_complete(Stage.PREPARE_INDEX) and record.attempts == 3
    events = [json.loads(line) for line in out.getvalue().splitlines()]
    retrying = [e for e in events if e["type"] == "stage_retrying"]
    assert [(e["retry"], e["delay_s"]) for e in retrying] == [(1, 5.0), (2, 7.0)]
    assert "ServiceError" in retrying[0]["error"]


def test_pipeline_gives_up_after_the_delays_and_never_retries_a_permanent_error(
    s3: S3Client, tmp_path: Path
) -> None:
    ctx, _, lock = _pipeline_ctx(s3, tmp_path)
    waits: list[float] = []
    stage = _FlakyStage([ConnectionResetError(str(i)) for i in range(10)])
    with pytest.raises(PipelineError):
        Pipeline([stage], retry_delays=(1.0, 2.0), sleep=waits.append).run(
            ctx, lock, until=Stage.PREPARE_INDEX
        )
    assert stage.runs == 3 and waits == [1.0, 2.0]

    ctx, _, lock = _pipeline_ctx(s3, tmp_path / "second")
    waits.clear()
    stage = _FlakyStage([ValueError("mapping is wrong")])
    with pytest.raises(PipelineError):
        Pipeline([stage], sleep=waits.append).run(ctx, lock, until=Stage.PREPARE_INDEX)
    assert stage.runs == 1 and not waits
