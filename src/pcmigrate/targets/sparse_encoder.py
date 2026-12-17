"""Sparse encoders: text to sparse vectors through a hosted embedding model (ADR-017).

The first provider is Pinecone Inference (``pinecone-sparse-english-v0``). Generation is
client-side on the runner because bulk import does not embed and a document index's
``sparse_vector`` field declares no model. Query-time encoding must use the same model with
``input_type: query``.
"""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Literal, Protocol

import pinecone

from pcmigrate.config.mapping import DEFAULT_SPARSE_MODEL, SparseModelSpec
from pcmigrate.core.canonical import SparseVector
from pcmigrate.report import limits
from pcmigrate.targets.pinecone_client import SDK_RETRIES

InputType = Literal["passage", "query"]
DEFAULT_MAX_BATCH = 96
REQUEST_BYTES_BUDGET = limits.SPARSE_MODEL_REQUEST_MAX_BYTES // 2
TRUNCATE_CHARS_PER_TOKEN = 16
PAYLOAD_TOO_LARGE = 413
RATE_LIMIT_WAIT_SECONDS = 10.0
RATE_LIMIT_PATIENCE_SECONDS = 900.0


class SparseEncodingError(RuntimeError):
    """The model did not return sparse vectors, or returned the wrong number of them."""


@dataclass(frozen=True, slots=True)
class EncoderLimits:
    """What one request may carry."""

    max_batch: int
    max_tokens: int


@dataclass
class EncoderUsage:
    """Tokens and requests consumed so far."""

    texts: int = 0
    tokens: int = 0
    requests: int = 0
    rate_limited: int = 0

    def add(self, *, texts: int, tokens: int, requests: int = 1) -> None:
        """Accumulate one response."""
        self.texts += texts
        self.tokens += tokens
        self.requests += requests


class SparseEncoder(Protocol):
    """Text in, sparse vectors out, one per input and in input order."""

    model: str

    def limits(self) -> EncoderLimits:
        """Batch and sequence limits of the model."""
        ...

    def usage(self) -> EncoderUsage:
        """Consumption so far."""
        ...

    def encode(self, texts: Sequence[str], *, input_type: InputType) -> list[SparseVector]:
        """Encode every text; raises SparseEncodingError on a non-sparse response."""
        ...


def estimate_tokens(text: str) -> int:
    """A rough token count for throttling before the model reports the real one."""
    return len(text) // limits.CHARS_PER_TOKEN + 1


def request_bytes(text: str) -> int:
    """What *text* adds to a request body: its JSON string, escapes included."""
    return len(json.dumps(text)) + 1


def clip_text(text: str, max_tokens: int) -> str:
    """Cut *text* to a prefix the model would truncate anyway, at a word boundary.

    The model reads ``max_tokens`` word pieces and drops the rest, but the API buffers the
    whole request first and refuses a body over 2 MB. English runs four to six characters
    a token, so sixteen a token keeps every token the model would have read.
    """
    cap = max_tokens * TRUNCATE_CHARS_PER_TOKEN
    if len(text) <= cap:
        return text
    head = text[:cap]
    if text[cap].isspace():
        return head
    words = head.rsplit(None, 1)
    return words[0] if len(words) == 2 else head


def pack_batches(texts: Sequence[str], max_batch: int, max_bytes: int) -> list[list[str]]:
    """Split *texts* in order into batches of at most *max_batch* texts and *max_bytes*.

    A text larger than *max_bytes* travels alone.
    """
    batches: list[list[str]] = []
    current: list[str] = []
    used = 0
    for text in texts:
        size = request_bytes(text)
        if current and (len(current) >= max_batch or used + size > max_bytes):
            batches.append(current)
            current, used = [], 0
        current.append(text)
        used += size
    if current:
        batches.append(current)
    return batches


class TokenThrottle:
    """A per-minute token budget shared by the encoder's worker threads."""

    def __init__(
        self,
        tokens_per_minute: int | None,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._budget = tokens_per_minute
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._window_start = clock()
        self._window = 0
        self._used = 0

    def acquire(self, tokens: int) -> int:
        """Block until *tokens* fit in the current minute; return that minute's number."""
        if self._budget is None:
            return 0
        while True:
            with self._lock:
                now = self._clock()
                if now - self._window_start >= 60.0:
                    self._window_start = now
                    self._window += 1
                    self._used = 0
                if self._used + tokens <= self._budget or self._used == 0:
                    self._used += tokens
                    return self._window
                wait = 60.0 - (now - self._window_start)
            self._sleep(max(wait, 0.05))

    def settle(self, window: int, estimated: int, actual: int) -> None:
        """Replace an estimate taken in *window* with what the model counted."""
        if self._budget is None:
            return
        with self._lock:
            if window == self._window:
                self._used = max(0, self._used + actual - estimated)


class PineconeSparseEncoder:
    """Pinecone Inference sparse embeddings through the SDK, batched and throttled."""

    def __init__(
        self,
        api_key: str,
        model: str = DEFAULT_SPARSE_MODEL,
        *,
        truncate: Literal["END", "NONE"] = "END",
        max_tokens: int | None = None,
        tokens_per_minute: int | None = None,
        workers: int = 4,
        client: Any = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.model = model
        self._pc = (
            client
            if client is not None
            else pinecone.Pinecone(
                api_key=api_key, source_tag="pcmigrate", retry_config=SDK_RETRIES
            )
        )
        self._truncate = truncate
        self._max_tokens = max_tokens
        self._workers = max(1, workers)
        self._clock = clock
        self._sleep = sleep
        self._throttle = TokenThrottle(tokens_per_minute, clock=clock, sleep=sleep)
        self._usage = EncoderUsage()
        self._usage_lock = threading.Lock()
        self._limits: EncoderLimits | None = None

    @classmethod
    def from_spec(
        cls, api_key: str, spec: SparseModelSpec, *, workers: int = 4, **kwargs: Any
    ) -> PineconeSparseEncoder:
        """An encoder for the mapping's model spec."""
        return cls(
            api_key,
            spec.name,
            truncate=spec.truncate,
            max_tokens=spec.max_tokens,
            workers=workers,
            **kwargs,
        )

    def limits(self) -> EncoderLimits:
        """Read the model's batch and sequence limits once, and check it is sparse."""
        if self._limits is None:
            info = self._pc.inference.get_model(model=self.model)
            vector_type = getattr(info, "vector_type", None)
            if vector_type not in (None, "sparse"):
                raise SparseEncodingError(
                    f"{self.model} produces {vector_type} vectors, not sparse"
                )
            max_batch = int(getattr(info, "max_batch_size", None) or DEFAULT_MAX_BATCH)
            max_tokens = int(
                getattr(info, "max_sequence_length", None) or limits.SPARSE_MODEL_DEFAULT_TOKENS
            )
            self._limits = EncoderLimits(max_batch=max_batch, max_tokens=max_tokens)
        return self._limits

    def usage(self) -> EncoderUsage:
        """Consumption so far."""
        return self._usage

    def _parameters(self, input_type: InputType) -> dict[str, Any]:
        parameters: dict[str, Any] = {"input_type": input_type, "truncate": self._truncate}
        if self._max_tokens is not None:
            parameters["max_tokens_per_sequence"] = self._max_tokens
        return parameters

    def _estimate(self, texts: Sequence[str]) -> int:
        """Tokens the model will count: it stops at its sequence limit when truncating."""
        estimates = (estimate_tokens(t) for t in texts)
        if self._truncate != "END":
            return sum(estimates)
        cap = self._max_tokens or self.limits().max_tokens
        return sum(min(e, cap) for e in estimates)

    def _request(self, texts: Sequence[str], input_type: InputType) -> tuple[Any, int, int]:
        """One embed call, waiting out rate limiting; returns response, window, estimate.

        The SDK retries a 429 six times; past that the minute's allowance is spent by
        this run or another client of the project, so wait for it instead of failing the
        part and re-encoding it.
        """
        estimate = self._estimate(texts)
        limited_since: float | None = None
        while True:
            window = self._throttle.acquire(estimate)
            try:
                response = self._pc.inference.embed(
                    model=self.model, inputs=list(texts), parameters=self._parameters(input_type)
                )
            except pinecone.RateLimitError as err:
                now = self._clock()
                limited_since = now if limited_since is None else limited_since
                delay = min(max(err.retry_after or RATE_LIMIT_WAIT_SECONDS, 1.0), 60.0)
                if now - limited_since + delay > RATE_LIMIT_PATIENCE_SECONDS:
                    raise
                with self._usage_lock:
                    self._usage.rate_limited += 1
                self._sleep(delay)
                continue
            return response, window, estimate

    def _embed(self, texts: Sequence[str], input_type: InputType) -> list[SparseVector]:
        response, window, estimate = self._request(texts, input_type)
        if getattr(response, "vector_type", "sparse") != "sparse":
            raise SparseEncodingError(f"{self.model} returned {response.vector_type} vectors")
        data = list(response.data)
        if len(data) != len(texts):
            raise SparseEncodingError(f"{self.model} returned {len(data)} vectors for {len(texts)}")
        tokens = int(getattr(getattr(response, "usage", None), "total_tokens", 0) or 0)
        if tokens:
            self._throttle.settle(window, estimate, tokens)
        with self._usage_lock:
            self._usage.add(texts=len(texts), tokens=tokens)
        return [
            SparseVector(
                [int(i) for i in item.sparse_indices], [float(v) for v in item.sparse_values]
            )
            for item in data
        ]

    def _embed_shrinking(self, texts: Sequence[str], input_type: InputType) -> list[SparseVector]:
        """Embed one batch, halving it when the API refuses the request body as too large."""
        try:
            return self._embed(texts, input_type)
        except pinecone.ApiError as err:
            if err.status_code != PAYLOAD_TOO_LARGE:
                raise
            if len(texts) == 1:
                raise SparseEncodingError(
                    f"{self.model} refused one text of {request_bytes(texts[0])} bytes as too "
                    "large for a request; set sparse.model.truncate to END or shorten the "
                    "text fields"
                ) from err
        half = len(texts) // 2
        return self._embed_shrinking(texts[:half], input_type) + self._embed_shrinking(
            texts[half:], input_type
        )

    def encode(self, texts: Sequence[str], *, input_type: InputType) -> list[SparseVector]:
        """Encode in batches sized for the model and the request body, preserving order."""
        if not texts:
            return []
        model_limits = self.limits()
        if self._truncate == "END":
            max_tokens = self._max_tokens or model_limits.max_tokens
            texts = [clip_text(text, max_tokens) for text in texts]
        batches = pack_batches(texts, model_limits.max_batch, REQUEST_BYTES_BUDGET)
        if len(batches) == 1 or self._workers == 1:
            return [v for batch in batches for v in self._embed_shrinking(batch, input_type)]
        with ThreadPoolExecutor(max_workers=self._workers) as pool:
            results = list(pool.map(lambda b: self._embed_shrinking(b, input_type), batches))
        return [v for batch in results for v in batch]
