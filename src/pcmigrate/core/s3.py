"""Small boto3 helpers shared by the manifest store, canonical writer, and emitters."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


@dataclass(frozen=True, slots=True)
class S3Location:
    """A bucket and key or key prefix."""

    bucket: str
    key: str

    @property
    def uri(self) -> str:
        """The s3:// form."""
        return f"s3://{self.bucket}/{self.key}"

    def join(self, *parts: str) -> S3Location:
        """Append path segments to the key."""
        key = "/".join([self.key.rstrip("/"), *[p.strip("/") for p in parts]])
        return S3Location(self.bucket, key)

    @classmethod
    def parse(cls, uri: str) -> S3Location:
        """Parse an s3://bucket/key URI."""
        if not uri.startswith("s3://"):
            raise ValueError(f"not an S3 URI: {uri!r}")
        bucket, _, key = uri[len("s3://") :].partition("/")
        if not bucket:
            raise ValueError(f"S3 URI has no bucket: {uri!r}")
        return cls(bucket, key)


AWS_MAX_RETRIES = 10


def make_aws_client(service: str, region: str) -> Any:
    """A boto3 client that backs off and retries throttling, 5xx, and dropped connections.

    boto3's default gives up after four quick attempts, which a throttled Glue, OSIS, or
    S3 call in a long stage outlasts.
    """
    config = Config(retries={"mode": "standard", "max_attempts": AWS_MAX_RETRIES})
    return boto3.client(service, region_name=region, config=config)  # type: ignore[call-overload]


def make_client(region: str) -> S3Client:
    """Create an S3 client for *region*."""
    client: S3Client = make_aws_client("s3", region)
    return client


def ensure_bucket(
    s3: S3Client, bucket: str, region: str, tags: dict[str, str] | None = None
) -> bool:
    """Create *bucket* with public access blocked unless it exists; True when created.

    The manifest lives in the staging bucket, so the bucket has to exist before the first
    stage runs; the base stack then configures encryption, versioning, and lifecycle on it
    (ADR-003).
    """
    try:
        s3.head_bucket(Bucket=bucket)
        return False
    except ClientError as err:
        if not is_not_found(err):
            raise
    if region == "us-east-1":
        s3.create_bucket(Bucket=bucket)
    else:
        s3.create_bucket(
            Bucket=bucket,
            CreateBucketConfiguration={"LocationConstraint": region},  # type: ignore[typeddict-item]
        )
    s3.put_public_access_block(
        Bucket=bucket,
        PublicAccessBlockConfiguration={
            "BlockPublicAcls": True,
            "IgnorePublicAcls": True,
            "BlockPublicPolicy": True,
            "RestrictPublicBuckets": True,
        },
    )
    if tags:
        s3.put_bucket_tagging(
            Bucket=bucket, Tagging={"TagSet": [{"Key": k, "Value": v} for k, v in tags.items()]}
        )
    return True


def error_code(err: ClientError) -> str:
    """The AWS error code carried by a botocore ClientError."""
    code = err.response.get("Error", {}).get("Code", "")
    return str(code)


def is_precondition_failed(err: ClientError) -> bool:
    """True for the 412 that S3 returns when If-Match or If-None-Match is not satisfied."""
    return error_code(err) in {"PreconditionFailed", "412"}


def is_not_found(err: ClientError) -> bool:
    """True when the object does not exist."""
    return error_code(err) in {"NoSuchKey", "404", "NotFound"}


def list_keys(s3: S3Client, bucket: str, prefix: str) -> list[str]:
    """Every key under *prefix*, in lexical order."""
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
    return sorted(keys)
