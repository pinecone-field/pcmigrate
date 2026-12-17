"""MigrationConfig: top-level run configuration. Holds secret ARNs, never secrets (ADR-014)."""

from __future__ import annotations

from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from pcmigrate.config._secrets import reject_secret_values, require_secret_arn
from pcmigrate.config.aws import ResourceNames, resource_tags, validate_name_prefix, validate_tags

MiB = 1024 * 1024


class ImportBucket(BaseModel):
    """A bucket in another account that Pinecone imports from (ADR-019).

    Pinecone imports into a BYOC index only from a bucket in the BYOC deployment's cloud
    account. The replicate stage copies emitted import batches here; ``prefix`` defaults to
    the migration id, ``region`` to ``aws_region``, and ``kms_key_arn`` to the bucket's
    default encryption.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str = Field(min_length=3, max_length=63)
    region: str | None = None
    prefix: str | None = Field(default=None, pattern=r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$")
    kms_key_arn: str | None = Field(default=None, pattern=r"^arn:aws[a-z-]*:kms:")


class MigrationConfig(BaseModel):
    """Everything a run needs besides the mapping: where to stage, which secrets, how wide."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    migration_id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")
    bucket: str = Field(min_length=3, max_length=63)
    bucket_mode: Literal["create", "adopt"] = "create"
    aws_region: str
    pinecone_api_key_secret: str
    kms_key_arn: str | None = None
    storage_integration_id: str | None = None
    pinecone_storage_principal_arn: str | None = None
    pinecone_storage_external_id: str | None = None
    workers: int = Field(default=4, ge=1, le=64)
    embedding_tokens_per_minute: int | None = Field(default=None, ge=1000)
    partition_rows: int = Field(default=2_000_000, ge=1000)
    canonical_part_bytes: int = Field(default=256 * MiB, ge=8 * MiB)
    import_part_bytes: int = Field(default=768 * MiB, ge=8 * MiB)
    lock_ttl_seconds: int = Field(default=300, ge=30)
    name_prefix: str | None = None
    tags: dict[str, str] = Field(default_factory=dict)
    import_bucket: ImportBucket | None = None

    @field_validator("tags")
    @classmethod
    def _tags_follow_aws_rules(cls, value: dict[str, str]) -> dict[str, str]:
        return validate_tags(value)

    @field_validator("pinecone_api_key_secret")
    @classmethod
    def _api_key_is_arn(cls, value: str) -> str:
        return require_secret_arn(value, "pinecone_api_key_secret")

    @model_validator(mode="after")
    def _no_secret_values(self) -> Self:
        for name, value in self.model_dump().items():
            if isinstance(value, str):
                reject_secret_values(value, name)
        validate_name_prefix(self.name_prefix, self.migration_id)
        if self.import_bucket is not None:
            if self.import_bucket.name == self.bucket:
                raise ValueError("import_bucket.name must differ from bucket")
            for name in ("name", "region", "prefix", "kms_key_arn"):
                value = getattr(self.import_bucket, name)
                if isinstance(value, str):
                    reject_secret_values(value, f"import_bucket.{name}")
        return self

    @property
    def names(self) -> ResourceNames:
        """Physical names of the AWS resources this run creates (ADR-002)."""
        return ResourceNames(self.migration_id, self.name_prefix)

    @property
    def resource_tags(self) -> dict[str, str]:
        """Customer tags plus the tool's own, for every AWS resource this run creates."""
        return resource_tags(self.migration_id, self.tags)

    @property
    def root_prefix(self) -> str:
        """Key prefix under the bucket for this run, without a trailing slash."""
        return self.migration_id

    def zone(self, name: str) -> str:
        """Key prefix for one S3 zone from ADR-003: raw, canonical, import, rejects, manifest."""
        return f"{self.root_prefix}/{name}"

    def zone_uri(self, name: str) -> str:
        """S3 URI for one zone, with a trailing slash."""
        return f"s3://{self.bucket}/{self.zone(name)}/"

    def import_zone(self) -> str:
        """Key prefix of the replicated import zone in the import bucket (ADR-019)."""
        if self.import_bucket is None:
            raise RuntimeError("no import_bucket configured")
        root = (self.import_bucket.prefix or self.migration_id).strip("/")
        return f"{root}/import"

    def import_batch_uri(self, batch_id: str) -> str:
        """The URI the import stage hands Pinecone for *batch_id* when replicating."""
        if self.import_bucket is None:
            raise RuntimeError("no import_bucket configured")
        return f"s3://{self.import_bucket.name}/{self.import_zone()}/{batch_id}/"
