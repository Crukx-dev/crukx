"""Crukx durable workflows for Python.

>>> from crukx import Crukx
>>> c = Crukx({"dbPath": ":memory:"})
>>> result = c.workflow("wf", {"runId": "r1"}, lambda ctx: ctx.step("a", {}, lambda s: 1) + 1)
>>> result
2
"""

from __future__ import annotations

from .core import Crukx, WorkflowContext
from .errors import (
    CrukxError,
    DuplicateStepError,
    FatalStepError,
    IdempotencyConflictError,
    IdempotencyKeyInUseError,
    IntegrityError,
    InvalidArgumentError,
    LeaseLostError,
    NonSerializableError,
    RunInProgressError,
    SideEffectUncertainError,
    StepTimeoutError,
)
from .json import canonicalize, sha256
from .store import Store

__all__ = [
    "Crukx",
    "CrukxError",
    "DuplicateStepError",
    "FatalStepError",
    "IdempotencyConflictError",
    "IdempotencyKeyInUseError",
    "IntegrityError",
    "InvalidArgumentError",
    "LeaseLostError",
    "NonSerializableError",
    "RunInProgressError",
    "SideEffectUncertainError",
    "StepTimeoutError",
    "Store",
    "WorkflowContext",
    "canonicalize",
    "sha256",
]

__version__ = "0.1.0-preview.0"
