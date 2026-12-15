"""Index creation survives a request timeout: the index the request created is picked up."""

from types import SimpleNamespace

import pytest

from pcmigrate.targets import pinecone_client
from pcmigrate.targets.pinecone_client import SdkGateway


class FakePinecone:
    def __init__(self, appears_after: int) -> None:
        self.appears_after = appears_after
        self.describes = 0
        self.indexes = SimpleNamespace(create=self._create)
        self.model = SimpleNamespace(
            name="byoc-docs",
            host="byoc-docs.svc.env.byoc.pinecone.io",
            schema=SimpleNamespace(
                fields={
                    "dense": {"type": "dense_vector", "dimension": 8, "metric": "cosine"},
                    "sparse": {"type": "sparse_vector"},
                }
            ),
            deployment=SimpleNamespace(
                deployment_type="byoc", environment="aws-us-east-1-abcd.byoc"
            ),
            status=SimpleNamespace(ready=False),
            read_capacity=None,
        )

    def _create(self, **kwargs: object) -> SimpleNamespace:
        assert kwargs.get("timeout") == -1, "the SDK's own readiness poll is skipped"
        raise RuntimeError("Request timed out (ReadTimeout)")

    def create_index(self, **kwargs: object) -> SimpleNamespace:
        return self._create(**kwargs)

    def has_index(self, name: str) -> bool:
        self.describes += 1
        return self.describes >= self.appears_after

    def describe_index(self, name: str) -> SimpleNamespace:
        return self.model


def test_create_recovers_the_index_the_timed_out_request_made(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pinecone_client.time, "sleep", lambda s: None)
    gateway = SdkGateway("pcsk_offline_test_key")
    fake = FakePinecone(appears_after=3)
    gateway._pc = fake  # type: ignore[assignment]
    info = gateway.create_document_index(
        "byoc-docs",
        fields={"dense": {"type": "dense_vector", "dimension": 8, "metric": "cosine"}},
        cloud="aws",
        region="us-east-1",
        environment="aws-us-east-1-abcd.byoc",
    )
    assert info.name == "byoc-docs" and info.deployment == "byoc" and info.ready is False
    assert fake.describes == 3


def test_create_gives_up_when_the_index_never_appears(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pinecone_client.time, "sleep", lambda s: None)
    clock = iter(range(0, 10_000, 60))
    monkeypatch.setattr(pinecone_client.time, "monotonic", lambda: float(next(clock)))
    gateway = SdkGateway("pcsk_offline_test_key")
    gateway._pc = FakePinecone(appears_after=10_000)  # type: ignore[assignment]
    with pytest.raises(RuntimeError, match="timed out"):
        gateway.create_index(
            "byoc-docs", dimension=8, metric="cosine", cloud="aws", region="us-east-1"
        )


def test_other_create_errors_are_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    gateway = SdkGateway("pcsk_offline_test_key")
    fake = FakePinecone(appears_after=1)

    def boom(**kwargs: object) -> None:
        raise RuntimeError("[422] Failed to deserialize the JSON body")

    fake.indexes = SimpleNamespace(create=boom)
    gateway._pc = fake  # type: ignore[assignment]
    with pytest.raises(RuntimeError, match="422"):
        gateway.create_document_index(
            "x",
            fields={"dense": {"type": "dense_vector", "dimension": 8, "metric": "cosine"}},
            cloud="aws",
            region="us-east-1",
        )
    assert fake.describes == 0
