# ADR-006: Checkpointed stage state machine, manifest in S3

**Status:** Proposed

## Context

Migrations run for hours and fail for mundane reasons: a lost runner, an expired credential, a network blip. Restarting from zero is unacceptable, and introducing a database for coordination adds infrastructure the customer has to approve.

## Decision

The stages run in order:

`introspect → approve → provision → prepare_index → export → transform → emit → replicate → import → validate → sync → cutover → teardown`

`replicate` (ADR-019, added 2026-11-03) copies import batches to a bucket in another account and marks itself skipped when no such bucket is configured.

Each stage is idempotent and records per-partition progress in `manifest/state.json`. A single-writer lock uses S3 conditional writes (`If-None-Match` / `If-Match`).

**Waiting for transient failures (added 2026-12-17).** A dropped connection, a request
timeout, throttling, or a 5xx answer is waited for at three levels, each bounded:

- **Clients.** Every boto3 client comes from `core/s3.py` `make_aws_client` (standard retry
  mode, ten retries). Both Pinecone clients take `SDK_RETRIES` (six retries, up to 60 s
  apart, honouring `Retry-After`). `OpenSearchClient` repeats a request after 2, 10, and
  30 s on connection errors, timeouts, and 5xx; it leaves 429 backpressure to its callers,
  which answer with a smaller page.
- **The sparse encoder** waits out rate limiting for up to 15 minutes (ADR-017).
- **The pipeline** runs a stage again after 30 s, 2 min, and 5 min when it failed on an
  error `core/retry.py` `is_transient` recognizes, emitting `stage_retrying`. This is the
  `resume` an operator would type, and it is safe for the same reason: every stage resumes
  from its manifest record.

Anything else fails at once: a rejected request, a permission error, a validation failure,
or a stage's own wait running out (a bare `TimeoutError`). The Glue job is unchanged; Spark
retries its tasks.

## Consequences

- Any host can resume a run. No DynamoDB is needed in v1.
- Each stage needs a defined "already done" check (`is_complete(manifest)`), and tests must kill and resume each stage.
