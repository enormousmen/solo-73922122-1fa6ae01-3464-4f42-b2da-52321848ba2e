"""Pydantic request models and validation helpers."""

from __future__ import annotations

import re
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

# DNS-1123 subdomain, matching Kubernetes object names.
_DNS_LABEL_RE = re.compile(
    r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$"
)

# Same pattern, exported for FastAPI path parameters.
K8S_NAME_PATTERN = _DNS_LABEL_RE.pattern

K8sName = Annotated[str, StringConstraints(min_length=1, max_length=253)]

# Qualified finalizer name, e.g. "example.com/hold-configmap".
FINALIZER_RE = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9._/-]*[A-Za-z0-9])?$")


def validate_k8s_name(value: str) -> str:
    if not _DNS_LABEL_RE.match(value):
        raise ValueError(
            "must be a lowercase DNS-1123 subdomain "
            "(a-z, 0-9, '-', '.', max 253 chars)"
        )
    return value


class JobCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: K8sName
    labels: dict[str, str] = Field(default_factory=dict)

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return validate_k8s_name(value)

    @field_validator("labels")
    @classmethod
    def _labels(cls, value: dict[str, str]) -> dict[str, str]:
        if len(value) > 64:
            raise ValueError("at most 64 labels are allowed")
        for key, item in value.items():
            if not key or len(key) > 253 or len(item) > 253:
                raise ValueError("label keys and values must be 1-253 characters")
        return value


class ConfigMapCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: K8sName
    finalizers: list[str] = Field(default_factory=list)
    data: dict[str, str] = Field(default_factory=dict)

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return validate_k8s_name(value)

    @field_validator("finalizers")
    @classmethod
    def _finalizers(cls, value: list[str]) -> list[str]:
        seen: set[str] = set()
        for finalizer in value:
            if not FINALIZER_RE.match(finalizer) or len(finalizer) > 253:
                raise ValueError(
                    f"invalid finalizer {finalizer!r}: expected a qualified name "
                    "such as 'example.com/hold'"
                )
            if finalizer in seen:
                raise ValueError(f"duplicate finalizer {finalizer!r}")
            seen.add(finalizer)
        return value


class ShiftCreate(BaseModel):
    """One tick of a CronJob schedule.

    ``scheduled_at`` is the planned start time in Unix seconds and
    ``job_name`` the Job to build for it.  Only the latest schedule time
    is kept: older times are dropped without backfill, and a retry of the
    latest time reuses the job name registered the first time.
    """

    model_config = ConfigDict(extra="forbid")

    scheduled_at: int = Field(
        ge=0,
        description="Planned start of this round, in Unix seconds.",
    )
    job_name: K8sName

    @field_validator("job_name")
    @classmethod
    def _job_name(cls, value: str) -> str:
        return validate_k8s_name(value)


class OwnerReferenceCreate(BaseModel):
    """A new ownerReference pointing at a Job.

    ``job_name`` is resolved at request time.  ``job_uid`` and
    ``configmap_uid`` are optional optimistic guards: when supplied they must
    match the live objects' UIDs.  This is how a caller proves it is not
    accidentally attaching across a same-name recreation.
    """

    model_config = ConfigDict(extra="forbid")

    job_name: K8sName
    job_uid: str | None = Field(default=None, min_length=8, max_length=64)
    configmap_uid: str | None = Field(default=None, min_length=8, max_length=64)

    @field_validator("job_name")
    @classmethod
    def _name(cls, value: str) -> str:
        return validate_k8s_name(value)


class FinalizerCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    finalizer: str

    @field_validator("finalizer")
    @classmethod
    def _finalizer(cls, value: str) -> str:
        if not FINALIZER_RE.match(value) or len(value) > 253:
            raise ValueError("invalid finalizer name")
        return value


class FinalizerRemove(BaseModel):
    """Confirmation that a finalizer's cleanup work is complete.

    ``uid`` is mandatory: completion is judged by UID, so a confirmation
    intended for a deleted ConfigMap can never release the finalizer of a
    same-name recreation.
    """

    model_config = ConfigDict(extra="forbid")

    finalizer: str
    uid: str = Field(
        min_length=8,
        max_length=64,
        description="UID of the ConfigMap whose finalizer completed.",
    )

    @field_validator("finalizer")
    @classmethod
    def _finalizer(cls, value: str) -> str:
        if not FINALIZER_RE.match(value) or len(value) > 253:
            raise ValueError("invalid finalizer name")
        return value
